import asyncio
import json
import time
import logging
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

import redis.asyncio as aioredis
from aiohttp import web

from src.nodes.base_node import BaseNode
from src.utils.config import NodeConfig
from src.utils.metrics import Timer


class MESIState(Enum):
    MODIFIED = "M"   # Dirty, only this node has it
    EXCLUSIVE = "E"  # Clean, only this node has it
    SHARED = "S"     # Clean, multiple nodes may have it
    INVALID = "I"    # Not valid, must fetch


@dataclass
class CacheLine:
    key: str
    value: Any
    state: MESIState
    last_access: float = field(default_factory=time.time)
    created_at: float = field(default_factory=time.time)
    ttl: Optional[float] = None
    version: int = 0

    def is_expired(self) -> bool:
        if self.ttl is None:
            return False
        return time.time() > self.created_at + self.ttl

    def is_valid(self) -> bool:
        return self.state != MESIState.INVALID and not self.is_expired()


class LRUCache:
    """LRU cache using OrderedDict for O(1) operations."""

    def __init__(self, capacity: int):
        self.capacity = capacity
        self._store: OrderedDict[str, CacheLine] = OrderedDict()

    def get(self, key: str) -> Optional[CacheLine]:
        if key not in self._store:
            return None
        self._store.move_to_end(key)
        return self._store[key]

    def put(self, key: str, line: CacheLine) -> Optional[str]:
        """Returns evicted key if capacity exceeded."""
        evicted = None
        if key in self._store:
            self._store.move_to_end(key)
        else:
            if len(self._store) >= self.capacity:
                evicted, _ = self._store.popitem(last=False)
        self._store[key] = line
        return evicted

    def remove(self, key: str) -> Optional[CacheLine]:
        return self._store.pop(key, None)

    def invalidate(self, key: str):
        line = self._store.get(key)
        if line:
            line.state = MESIState.INVALID

    def keys(self) -> List[str]:
        return list(self._store.keys())

    def __contains__(self, key: str) -> bool:
        return key in self._store

    def __len__(self) -> int:
        return len(self._store)


class MESIProtocol:
    """
    MESI cache coherence protocol implementation.

    State transitions:
    - Read hit (M/E/S):  return data
    - Read miss (I):     broadcast BusRd, get data, state → S (or E if exclusive)
    - Write hit (M):     write locally
    - Write hit (E):     write locally, state → M
    - Write hit (S):     broadcast BusRdX → invalidate all → state → M
    - Write miss (I):    broadcast BusRdX → fetch + invalidate → state → M
    - Eviction (M):      write-back to Redis
    """

    def __init__(self, node_id: str, peers: List[str], send_fn, redis_client, capacity: int):
        self.node_id = node_id
        self.peers = list(peers)
        self._send = send_fn
        self._redis = redis_client
        self._cache = LRUCache(capacity)
        self.logger = logging.getLogger(f"{node_id}.mesi")

        # Metrics
        self.hits = 0
        self.misses = 0
        self.invalidations_sent = 0
        self.invalidations_received = 0
        self.writebacks = 0
        self.state_transitions: Dict[str, int] = {}

    def _record_transition(self, from_state: MESIState, to_state: MESIState):
        key = f"{from_state.value}→{to_state.value}"
        self.state_transitions[key] = self.state_transitions.get(key, 0) + 1

    async def read(self, key: str) -> Tuple[Optional[Any], MESIState]:
        line = self._cache.get(key)

        if line and line.is_valid():
            # Cache hit
            self.hits += 1
            line.last_access = time.time()
            return line.value, line.state

        # Cache miss — broadcast BusRd to all peers
        self.misses += 1
        responses = await self._broadcast_bus_rd(key)

        # Find best response (prefer M state response = most up-to-date)
        best_value = None
        best_version = -1
        suppliers = 0

        for resp in responses:
            if resp and resp.get("has_data"):
                suppliers += 1
                version = resp.get("version", 0)
                if version > best_version:
                    best_version = version
                    best_value = resp.get("value")

        if best_value is None:
            # Try backing store (Redis)
            raw = await self._redis.get(f"cache:store:{key}")
            if raw:
                best_value = json.loads(raw)
                suppliers = 0  # only in backing store

        if best_value is None:
            return None, MESIState.INVALID

        # Determine state based on suppliers
        new_state = MESIState.SHARED if suppliers > 0 else MESIState.EXCLUSIVE
        new_line = CacheLine(key=key, value=best_value, state=new_state, version=best_version + 1)
        evicted = self._cache.put(key, new_line)
        if evicted:
            await self._handle_eviction(evicted)

        return best_value, new_state

    async def write(self, key: str, value: Any, ttl: Optional[float] = None) -> bool:
        line = self._cache.get(key)

        if line and line.is_valid():
            old_state = line.state
            if old_state == MESIState.MODIFIED:
                # Write directly, no broadcast needed
                line.value = value
                line.last_access = time.time()
                line.version += 1
                await self._redis.set(f"cache:store:{key}", json.dumps(value))
                return True

            if old_state == MESIState.EXCLUSIVE:
                # Upgrade to Modified, no broadcast needed
                self._record_transition(old_state, MESIState.MODIFIED)
                line.state = MESIState.MODIFIED
                line.value = value
                line.version += 1
                await self._redis.set(f"cache:store:{key}", json.dumps(value))
                return True

            if old_state == MESIState.SHARED:
                # Must invalidate all sharers first
                await self._broadcast_bus_rdx(key)
                self._record_transition(old_state, MESIState.MODIFIED)
                line.state = MESIState.MODIFIED
                line.value = value
                line.version += 1
                await self._redis.set(f"cache:store:{key}", json.dumps(value))
                return True
        else:
            # Write miss — broadcast BusRdX and write
            await self._broadcast_bus_rdx(key)
            new_line = CacheLine(key=key, value=value, state=MESIState.MODIFIED, ttl=ttl)
            evicted = self._cache.put(key, new_line)
            if evicted:
                await self._handle_eviction(evicted)
            await self._redis.set(f"cache:store:{key}", json.dumps(value))
            if ttl:
                await self._redis.expire(f"cache:store:{key}", int(ttl))
            return True

        return False

    async def delete(self, key: str) -> bool:
        line = self._cache.remove(key)
        await self._broadcast_bus_rdx(key)
        await self._redis.delete(f"cache:store:{key}")
        return line is not None

    # ─── Bus Operations ────────────────────────────────────────────────────────

    async def _broadcast_bus_rd(self, key: str) -> List[Dict]:
        tasks = [self._send(peer, "cache_bus_rd", {"key": key}) for peer in self.peers]
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        return [r for r in responses if isinstance(r, dict)]

    async def _broadcast_bus_rdx(self, key: str):
        self.invalidations_sent += 1
        tasks = [self._send(peer, "cache_bus_rdx", {"key": key}) for peer in self.peers]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def handle_bus_rd(self, key: str) -> Dict:
        """Another node wants to read this key. Supply data and transition to Shared."""
        line = self._cache.get(key)
        if not line or not line.is_valid():
            return {"has_data": False}

        old_state = line.state
        if old_state == MESIState.MODIFIED:
            # Write back before sharing
            await self._redis.set(f"cache:store:{key}", json.dumps(line.value))
            self.writebacks += 1
            self._record_transition(old_state, MESIState.SHARED)
            line.state = MESIState.SHARED
        elif old_state == MESIState.EXCLUSIVE:
            self._record_transition(old_state, MESIState.SHARED)
            line.state = MESIState.SHARED

        return {"has_data": True, "value": line.value, "version": line.version}

    async def handle_bus_rdx(self, key: str):
        """Another node wants exclusive access. Invalidate local copy."""
        line = self._cache.get(key)
        if line:
            old_state = line.state
            if old_state == MESIState.MODIFIED:
                # Write back before invalidating
                await self._redis.set(f"cache:store:{key}", json.dumps(line.value))
                self.writebacks += 1
            self._record_transition(old_state, MESIState.INVALID)
            self._cache.invalidate(key)
            self.invalidations_received += 1

    async def _handle_eviction(self, evicted_key: str):
        line = self._cache._store.get(evicted_key)
        if line and line.state == MESIState.MODIFIED:
            await self._redis.set(f"cache:store:{evicted_key}", json.dumps(line.value))
            self.writebacks += 1
            self.logger.debug(f'"Write-back on eviction: key={evicted_key}"')

    def get_stats(self) -> Dict:
        total = self.hits + self.misses
        hit_rate = self.hits / total if total > 0 else 0.0
        return {
            "hits": self.hits,
            "misses": self.misses,
            "hit_rate": round(hit_rate, 4),
            "invalidations_sent": self.invalidations_sent,
            "invalidations_received": self.invalidations_received,
            "writebacks": self.writebacks,
            "state_transitions": self.state_transitions,
            "cache_size": len(self._cache),
            "cache_capacity": self._cache.capacity,
        }


class CacheNode(BaseNode):
    """Distributed Cache node implementing MESI coherence protocol."""

    def __init__(self, config: NodeConfig):
        super().__init__(config)
        self._redis: Optional[aioredis.Redis] = None
        self._peers = config.cache_peers
        self._mesi: Optional[MESIProtocol] = None

        # Request latency histogram
        self._m_read_latency = self.metrics.histogram("cache_read_latency_seconds", "Cache read latency")
        self._m_write_latency = self.metrics.histogram("cache_write_latency_seconds", "Cache write latency")

    def setup_routes(self, app: web.Application):
        app.router.add_get("/cache/get", self._http_get)
        app.router.add_post("/cache/put", self._http_put)
        app.router.add_post("/cache/delete", self._http_delete)
        app.router.add_get("/cache/stats", self._http_stats)
        app.router.add_get("/cache/state", self._http_state)

    async def on_start(self):
        redis_url = f"redis://{self.config.redis_host}:{self.config.redis_port}/{self.config.redis_db}"
        self._redis = await aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)

        self._mesi = MESIProtocol(
            node_id=self.node_id,
            peers=self._peers,
            send_fn=self._cache_send,
            redis_client=self._redis,
            capacity=self.config.cache_capacity,
        )
        self.logger.info('"CacheNode started with MESI protocol"')

    async def on_stop(self):
        if self._redis:
            await self._redis.aclose()

    # ─── HTTP Handlers ─────────────────────────────────────────────────────────

    async def _http_get(self, request: web.Request) -> web.Response:
        key = request.rel_url.query.get("key")
        if not key:
            return web.json_response({"error": "key required"}, status=400)

        with Timer(self._m_read_latency):
            value, state = await self._mesi.read(key)

        if value is None:
            return web.json_response({"success": False, "key": key, "found": False})
        return web.json_response({
            "success": True,
            "key": key,
            "value": value,
            "state": state.value,
            "found": True,
        })

    async def _http_put(self, request: web.Request) -> web.Response:
        data = await request.json()
        key = data.get("key")
        value = data.get("value")
        ttl = data.get("ttl")

        if not key or value is None:
            return web.json_response({"error": "key and value required"}, status=400)

        with Timer(self._m_write_latency):
            success = await self._mesi.write(key, value, ttl)

        return web.json_response({"success": success, "key": key})

    async def _http_delete(self, request: web.Request) -> web.Response:
        data = await request.json()
        key = data.get("key")
        if not key:
            return web.json_response({"error": "key required"}, status=400)

        success = await self._mesi.delete(key)
        return web.json_response({"success": success, "key": key})

    async def _http_stats(self, request: web.Request) -> web.Response:
        stats = self._mesi.get_stats()
        stats["node_id"] = self.node_id
        stats["latency"] = {
            "read_avg": round(self._m_read_latency.get_avg() * 1000, 3),
            "read_p95": round(self._m_read_latency.get_percentile(95) * 1000, 3),
            "read_p99": round(self._m_read_latency.get_percentile(99) * 1000, 3),
            "write_avg": round(self._m_write_latency.get_avg() * 1000, 3),
            "write_p99": round(self._m_write_latency.get_percentile(99) * 1000, 3),
        }
        return web.json_response(stats)

    async def _http_state(self, request: web.Request) -> web.Response:
        key = request.rel_url.query.get("key")
        if not key:
            return web.json_response({"error": "key required"}, status=400)

        line = self._mesi._cache.get(key)
        if not line:
            return web.json_response({"key": key, "state": MESIState.INVALID.value, "found": False})
        return web.json_response({
            "key": key,
            "state": line.state.value,
            "version": line.version,
            "last_access": line.last_access,
            "found": True,
        })

    # ─── Bus Message Handling ──────────────────────────────────────────────────

    async def _cache_send(self, peer_url: str, msg_type: str, payload: Dict) -> Optional[Dict]:
        return await self.send_message(peer_url, msg_type, payload)

    async def handle_message(self, msg_type: str, sender: str, payload: Dict) -> Optional[Dict]:
        if not self._mesi:
            return {"error": "mesi not initialized"}
        if msg_type == "cache_bus_rd":
            return await self._mesi.handle_bus_rd(payload["key"])
        if msg_type == "cache_bus_rdx":
            await self._mesi.handle_bus_rdx(payload["key"])
            return {"success": True}
        return {"error": f"unknown: {msg_type}"}
