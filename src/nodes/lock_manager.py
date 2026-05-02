import asyncio
import json
import time
import uuid
import logging
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set

import redis.asyncio as aioredis
from aiohttp import web

from src.nodes.base_node import BaseNode
from src.consensus.raft import RaftNode, LogEntry
from src.utils.config import NodeConfig


class LockType(Enum):
    SHARED = "shared"
    EXCLUSIVE = "exclusive"


class LockStatus(Enum):
    GRANTED = "granted"
    WAITING = "waiting"
    RELEASED = "released"
    EXPIRED = "expired"


@dataclass
class LockRecord:
    lock_id: str
    resource: str
    lock_type: LockType
    client_id: str
    acquired_at: float
    ttl: float
    status: LockStatus = LockStatus.GRANTED

    def is_expired(self) -> bool:
        return time.time() > self.acquired_at + self.ttl


@dataclass
class WaitRecord:
    client_id: str
    resource: str
    lock_type: LockType
    requested_at: float
    ttl: float
    event: asyncio.Event = field(default_factory=asyncio.Event)
    granted_lock_id: Optional[str] = None


class DeadlockDetector:
    """Resource Allocation Graph cycle detection for distributed deadlock."""

    def __init__(self, node_id: str):
        self.logger = logging.getLogger(f"{node_id}.deadlock")
        # client_id → set of resources it holds
        self._holds: Dict[str, Set[str]] = defaultdict(set)
        # client_id → set of resources it waits for
        self._waits: Dict[str, Set[str]] = defaultdict(set)
        # resource → set of clients holding it
        self._resource_holders: Dict[str, Set[str]] = defaultdict(set)

    def record_hold(self, client_id: str, resource: str):
        self._holds[client_id].add(resource)
        self._resource_holders[resource].add(client_id)

    def remove_hold(self, client_id: str, resource: str):
        self._holds[client_id].discard(resource)
        self._resource_holders[resource].discard(client_id)

    def record_wait(self, client_id: str, resource: str):
        self._waits[client_id].add(resource)

    def remove_wait(self, client_id: str, resource: str):
        self._waits[client_id].discard(resource)

    def detect_cycles(self) -> List[List[str]]:
        """Find cycles in the resource allocation graph using DFS."""
        visited: Set[str] = set()
        rec_stack: Set[str] = set()
        cycles: List[List[str]] = []

        all_clients = set(self._holds.keys()) | set(self._waits.keys())

        def dfs(client: str, path: List[str]) -> bool:
            visited.add(client)
            rec_stack.add(client)
            path.append(client)

            # clients → resources waiting for → clients holding those resources
            for resource in self._waits.get(client, set()):
                for holder in self._resource_holders.get(resource, set()):
                    if holder == client:
                        continue
                    if holder not in visited:
                        if dfs(holder, path):
                            return True
                    elif holder in rec_stack:
                        cycle_start = path.index(holder)
                        cycles.append(path[cycle_start:] + [holder])
                        return True
            path.pop()
            rec_stack.discard(client)
            return False

        for client in all_clients:
            if client not in visited:
                dfs(client, [])

        return cycles

    def select_victim(self, cycle: List[str], wait_times: Dict[str, float]) -> str:
        """Select the client to kill (youngest wait = smallest acquired_at)."""
        return max(cycle, key=lambda c: wait_times.get(c, 0))


class LockManagerNode(BaseNode):
    """
    Distributed Lock Manager built on Raft consensus.
    Supports shared (read) and exclusive (write) locks with deadlock detection.
    """

    def __init__(self, config: NodeConfig):
        super().__init__(config)
        self._redis: Optional[aioredis.Redis] = None
        self._raft: Optional[RaftNode] = None
        self._peers = config.lock_peers

        # In-memory lock state (applied from Raft log)
        self._locks: Dict[str, LockRecord] = {}           # lock_id → LockRecord
        self._resource_locks: Dict[str, List[str]] = defaultdict(list)  # resource → [lock_ids]
        self._wait_queue: Dict[str, List[WaitRecord]] = defaultdict(list)

        self._deadlock_detector = DeadlockDetector(self.node_id)
        self._deadlock_task: Optional[asyncio.Task] = None
        self._expiry_task: Optional[asyncio.Task] = None

        # Metrics
        self._m_acquired = self.metrics.counter("locks_acquired_total", "Total locks acquired")
        self._m_released = self.metrics.counter("locks_released_total", "Total locks released")
        self._m_denied = self.metrics.counter("locks_denied_total", "Total lock requests denied")
        self._m_deadlocks = self.metrics.counter("deadlocks_detected_total", "Total deadlocks detected")
        self._m_active = self.metrics.gauge("locks_active", "Currently active locks")

    def setup_routes(self, app: web.Application):
        app.router.add_post("/lock/acquire", self._http_acquire)
        app.router.add_post("/lock/release", self._http_release)
        app.router.add_get("/lock/status", self._http_status)
        app.router.add_get("/lock/all", self._http_all)
        app.router.add_get("/raft/status", self._http_raft_status)

    async def on_start(self):
        # Connect to Redis
        redis_url = f"redis://{self.config.redis_host}:{self.config.redis_port}/{self.config.redis_db}"
        self._redis = await aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)

        # Init Raft
        self._raft = RaftNode(
            config=self.config,
            peers=self._peers,
            send_fn=self._raft_send,
            redis_client=self._redis,
        )
        self._raft.on_commit(self._apply_log_entry)
        await self._raft.start()

        # Background tasks
        self._deadlock_task = asyncio.create_task(self._deadlock_loop())
        self._expiry_task = asyncio.create_task(self._expiry_loop())
        self.logger.info('"LockManagerNode started"')

    async def on_stop(self):
        if self._deadlock_task:
            self._deadlock_task.cancel()
        if self._expiry_task:
            self._expiry_task.cancel()
        if self._raft:
            await self._raft.stop()
        if self._redis:
            await self._redis.aclose()

    # ─── HTTP Handlers ─────────────────────────────────────────────────────────

    async def _http_acquire(self, request: web.Request) -> web.Response:
        data = await request.json()
        resource = data.get("resource")
        lock_type_str = data.get("type", "exclusive")
        client_id = data.get("client_id")
        ttl = float(data.get("ttl_seconds", 30))

        if not resource or not client_id:
            return web.json_response({"error": "resource and client_id required"}, status=400)

        lock_type = LockType.SHARED if lock_type_str == "shared" else LockType.EXCLUSIVE
        result = await self._acquire_lock(resource, lock_type, client_id, ttl)
        return web.json_response(result)

    async def _http_release(self, request: web.Request) -> web.Response:
        data = await request.json()
        lock_id = data.get("lock_id")
        client_id = data.get("client_id")

        if not lock_id or not client_id:
            return web.json_response({"error": "lock_id and client_id required"}, status=400)

        result = await self._release_lock(lock_id, client_id)
        return web.json_response(result)

    async def _http_status(self, request: web.Request) -> web.Response:
        resource = request.rel_url.query.get("resource", "")
        locks = [
            asdict(self._locks[lid])
            for lid in self._resource_locks.get(resource, [])
            if lid in self._locks and not self._locks[lid].is_expired()
        ]
        for l in locks:
            l["lock_type"] = l["lock_type"].value if hasattr(l["lock_type"], "value") else l["lock_type"]
            l["status"] = l["status"].value if hasattr(l["status"], "value") else l["status"]
        return web.json_response({"resource": resource, "locks": locks})

    async def _http_all(self, request: web.Request) -> web.Response:
        active = []
        for lock in self._locks.values():
            if not lock.is_expired():
                d = {
                    "lock_id": lock.lock_id,
                    "resource": lock.resource,
                    "type": lock.lock_type.value,
                    "client_id": lock.client_id,
                    "acquired_at": lock.acquired_at,
                    "ttl": lock.ttl,
                    "expires_in": max(0, lock.acquired_at + lock.ttl - time.time()),
                }
                active.append(d)
        return web.json_response({
            "locks": active,
            "total": len(active),
            "raft_role": self._raft.role.value if self._raft else "unknown",
        })

    async def _http_raft_status(self, request: web.Request) -> web.Response:
        if not self._raft:
            return web.json_response({"error": "raft not initialized"}, status=503)
        return web.json_response(self._raft.get_status())

    # ─── Lock Logic ────────────────────────────────────────────────────────────

    async def _acquire_lock(
        self, resource: str, lock_type: LockType, client_id: str, ttl: float
    ) -> Dict[str, Any]:
        if not self._raft or not self._raft.is_leader():
            leader = self._raft.get_leader() if self._raft else None
            return {"success": False, "error": "not_leader", "leader": leader}

        # Check if lock can be granted immediately
        if not self._can_grant(resource, lock_type):
            # Register wait for deadlock detection
            self._deadlock_detector.record_wait(client_id, resource)
            wait = WaitRecord(
                client_id=client_id,
                resource=resource,
                lock_type=lock_type,
                requested_at=time.time(),
                ttl=ttl,
            )
            self._wait_queue[resource].append(wait)
            self._m_denied.inc()

            # Wait up to ttl seconds for the lock to become available
            try:
                await asyncio.wait_for(wait.event.wait(), timeout=min(ttl, 10.0))
            except asyncio.TimeoutError:
                self._wait_queue[resource].remove(wait)
                self._deadlock_detector.remove_wait(client_id, resource)
                return {"success": False, "error": "lock_timeout", "resource": resource}

            self._deadlock_detector.remove_wait(client_id, resource)
            if wait.granted_lock_id:
                lock = self._locks.get(wait.granted_lock_id)
                if lock:
                    self._m_acquired.inc()
                    self._m_active.inc()
                    return {
                        "success": True,
                        "lock_id": lock.lock_id,
                        "resource": resource,
                        "type": lock_type.value,
                        "ttl": ttl,
                    }
            return {"success": False, "error": "lock_unavailable"}

        # Submit to Raft
        lock_id = str(uuid.uuid4())
        result = await self._raft.submit("acquire_lock", {
            "lock_id": lock_id,
            "resource": resource,
            "lock_type": lock_type.value,
            "client_id": client_id,
            "acquired_at": time.time(),
            "ttl": ttl,
        })

        if not result["success"]:
            return {"success": False, "error": result.get("error", "raft_error")}

        self._m_acquired.inc()
        self._m_active.inc()
        return {
            "success": True,
            "lock_id": lock_id,
            "resource": resource,
            "type": lock_type.value,
            "ttl": ttl,
            "expires_at": time.time() + ttl,
        }

    async def _release_lock(self, lock_id: str, client_id: str) -> Dict[str, Any]:
        lock = self._locks.get(lock_id)
        if not lock:
            return {"success": False, "error": "lock_not_found"}
        if lock.client_id != client_id:
            return {"success": False, "error": "not_lock_owner"}
        if not self._raft or not self._raft.is_leader():
            return {"success": False, "error": "not_leader"}

        result = await self._raft.submit("release_lock", {
            "lock_id": lock_id,
            "client_id": client_id,
        })

        if result["success"]:
            self._m_released.inc()
            self._m_active.dec()
            return {"success": True, "lock_id": lock_id}
        return {"success": False, "error": result.get("error")}

    def _can_grant(self, resource: str, lock_type: LockType) -> bool:
        active = [
            self._locks[lid]
            for lid in self._resource_locks.get(resource, [])
            if lid in self._locks and not self._locks[lid].is_expired()
        ]
        if not active:
            return True
        if lock_type == LockType.EXCLUSIVE:
            return False
        # Shared lock: only allowed if all existing locks are shared
        return all(l.lock_type == LockType.SHARED for l in active)

    def _apply_acquire(self, data: Dict):
        lock = LockRecord(
            lock_id=data["lock_id"],
            resource=data["resource"],
            lock_type=LockType(data["lock_type"]),
            client_id=data["client_id"],
            acquired_at=data["acquired_at"],
            ttl=data["ttl"],
        )
        self._locks[lock.lock_id] = lock
        self._resource_locks[lock.resource].append(lock.lock_id)
        self._deadlock_detector.record_hold(lock.client_id, lock.resource)

    def _apply_release(self, data: Dict):
        lock_id = data["lock_id"]
        lock = self._locks.pop(lock_id, None)
        if lock:
            self._resource_locks[lock.resource].discard(lock_id) if hasattr(
                self._resource_locks[lock.resource], "discard"
            ) else (
                self._resource_locks[lock.resource].remove(lock_id)
                if lock_id in self._resource_locks[lock.resource]
                else None
            )
            self._deadlock_detector.remove_hold(lock.client_id, lock.resource)
            # Wake up waiting clients
            asyncio.create_task(self._notify_waiters(lock.resource))

    async def _notify_waiters(self, resource: str):
        waiters = self._wait_queue.get(resource, [])
        for waiter in list(waiters):
            if self._can_grant(resource, waiter.lock_type):
                lock_id = str(uuid.uuid4())
                self._apply_acquire({
                    "lock_id": lock_id,
                    "resource": resource,
                    "lock_type": waiter.lock_type.value,
                    "client_id": waiter.client_id,
                    "acquired_at": time.time(),
                    "ttl": waiter.ttl,
                })
                waiter.granted_lock_id = lock_id
                waiters.remove(waiter)
                waiter.event.set()
                if waiter.lock_type == LockType.EXCLUSIVE:
                    break

    async def _apply_log_entry(self, entry: LogEntry):
        if entry.command == "acquire_lock":
            self._apply_acquire(entry.data)
        elif entry.command == "release_lock":
            self._apply_release(entry.data)

    # ─── Deadlock Detection ────────────────────────────────────────────────────

    async def _deadlock_loop(self):
        while True:
            await asyncio.sleep(5.0)
            try:
                await self._check_deadlocks()
            except Exception as e:
                self.logger.error(f'"Deadlock check error: {e}"')

    async def _check_deadlocks(self):
        cycles = self._deadlock_detector.detect_cycles()
        for cycle in cycles:
            self._m_deadlocks.inc()
            wait_times = {}
            for lock in self._locks.values():
                if lock.client_id in cycle:
                    wait_times[lock.client_id] = lock.acquired_at
            victim = self._deadlock_detector.select_victim(cycle, wait_times)
            self.logger.warning(f'"Deadlock detected, killing victim={victim} cycle={cycle}"')
            # Force release all locks held by victim
            for lock in list(self._locks.values()):
                if lock.client_id == victim:
                    self._apply_release({"lock_id": lock.lock_id, "client_id": victim})

    # ─── Expiry Loop ───────────────────────────────────────────────────────────

    async def _expiry_loop(self):
        while True:
            await asyncio.sleep(1.0)
            for lock in list(self._locks.values()):
                if lock.is_expired():
                    self.logger.debug(f'"Lock {lock.lock_id} expired for {lock.client_id}"')
                    self._apply_release({"lock_id": lock.lock_id, "client_id": lock.client_id})
                    self._m_active.dec()

    # ─── Raft Message Handling ─────────────────────────────────────────────────

    async def _raft_send(self, peer_url: str, msg_type: str, payload: Dict) -> Optional[Dict]:
        return await self.send_message(peer_url, f"raft_{msg_type}", payload)

    async def handle_message(self, msg_type: str, sender: str, payload: Dict) -> Optional[Dict]:
        if not self._raft:
            return {"error": "raft not initialized"}
        if msg_type == "raft_request_vote":
            return await self._raft.handle_request_vote(sender, payload)
        if msg_type == "raft_append_entries":
            return await self._raft.handle_append_entries(sender, payload)
        return {"error": f"unknown message type: {msg_type}"}
