import asyncio
import json
import logging
import random
import time
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional

import redis.asyncio as aioredis

from src.utils.config import NodeConfig


class RaftRole(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    index: int
    command: str
    data: Dict[str, Any]


@dataclass
class RaftState:
    current_term: int = 0
    voted_for: Optional[str] = None
    log: List[Dict] = field(default_factory=list)


class RaftNode:
    """
    Raft consensus algorithm implementation.
    Manages leader election and log replication across a cluster of nodes.
    """

    def __init__(self, config: NodeConfig, peers: List[str], send_fn, redis_client):
        self.node_id = config.node_id
        self.peers = list(peers)
        self._send = send_fn
        self._redis = redis_client
        self.logger = logging.getLogger(f"{self.node_id}.raft")

        self.election_timeout_min = config.raft_election_timeout_min / 1000.0
        self.election_timeout_max = config.raft_election_timeout_max / 1000.0
        self.heartbeat_interval = config.raft_heartbeat_interval / 1000.0

        # Persistent state (backed by Redis)
        self.current_term: int = 0
        self.voted_for: Optional[str] = None
        self.log: List[LogEntry] = []

        # Volatile state
        self.role: RaftRole = RaftRole.FOLLOWER
        self.leader_id: Optional[str] = None
        self.commit_index: int = -1
        self.last_applied: int = -1

        # Leader-only volatile state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}

        # Internal
        self._votes_received: set = set()
        self._election_reset_event = asyncio.Event()
        self._tasks: List[asyncio.Task] = []
        self._state_machine_callbacks: List = []

        # Metrics
        self._elections_started = 0
        self._leader_changes = 0

    def on_commit(self, callback):
        """Register a callback for when a log entry is committed."""
        self._state_machine_callbacks.append(callback)

    async def start(self):
        await self._load_persistent_state()
        self._tasks.append(asyncio.create_task(self._election_timer()))
        self._tasks.append(asyncio.create_task(self._apply_loop()))
        self.logger.info(f"Raft node {self.node_id} started (term={self.current_term})")

    async def stop(self):
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    # ─── Public API ────────────────────────────────────────────────────────────

    def is_leader(self) -> bool:
        return self.role == RaftRole.LEADER

    def get_leader(self) -> Optional[str]:
        return self.leader_id

    async def submit(self, command: str, data: Dict[str, Any]) -> Dict[str, Any]:
        """Submit a command to be replicated. Only succeeds on leader."""
        if not self.is_leader():
            return {"success": False, "error": "not_leader", "leader": self.leader_id}

        entry = LogEntry(
            term=self.current_term,
            index=len(self.log),
            command=command,
            data=data,
        )
        self.log.append(entry)
        await self._persist_log()
        self.logger.info(f'"Appended log entry index={entry.index} command={command}"')

        # Replicate to followers and wait for quorum
        success = await self._replicate_and_commit(entry.index)
        if success:
            return {"success": True, "index": entry.index, "term": entry.term}
        return {"success": False, "error": "replication_failed"}

    def get_status(self) -> Dict[str, Any]:
        return {
            "node_id": self.node_id,
            "role": self.role.value,
            "term": self.current_term,
            "leader": self.leader_id,
            "log_length": len(self.log),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "peers": self.peers,
        }

    # ─── RPC Handlers ──────────────────────────────────────────────────────────

    async def handle_request_vote(self, sender: str, payload: Dict) -> Dict:
        term = payload["term"]
        candidate_id = payload["candidate_id"]
        last_log_index = payload["last_log_index"]
        last_log_term = payload["last_log_term"]

        if term > self.current_term:
            await self._become_follower(term)

        vote_granted = False
        if (
            term >= self.current_term
            and (self.voted_for is None or self.voted_for == candidate_id)
            and self._is_log_up_to_date(last_log_index, last_log_term)
        ):
            vote_granted = True
            self.voted_for = candidate_id
            await self._persist_state()
            self._reset_election_timer()

        self.logger.debug(f'"RequestVote from {candidate_id} term={term} granted={vote_granted}"')
        return {"term": self.current_term, "vote_granted": vote_granted}

    async def handle_append_entries(self, sender: str, payload: Dict) -> Dict:
        term = payload["term"]
        leader_id = payload["leader_id"]
        prev_log_index = payload["prev_log_index"]
        prev_log_term = payload["prev_log_term"]
        entries = payload.get("entries", [])
        leader_commit = payload["leader_commit"]

        if term < self.current_term:
            return {"term": self.current_term, "success": False}

        if term > self.current_term:
            await self._become_follower(term)

        self._reset_election_timer()
        self.leader_id = leader_id

        if self.role == RaftRole.CANDIDATE:
            self.role = RaftRole.FOLLOWER

        # Consistency check
        if prev_log_index >= 0:
            if len(self.log) <= prev_log_index:
                return {"term": self.current_term, "success": False}
            if self.log[prev_log_index].term != prev_log_term:
                # Remove conflicting entries
                self.log = self.log[:prev_log_index]
                await self._persist_log()
                return {"term": self.current_term, "success": False}

        # Append new entries
        insert_idx = prev_log_index + 1
        for i, entry_dict in enumerate(entries):
            idx = insert_idx + i
            entry = LogEntry(**entry_dict)
            if idx < len(self.log):
                if self.log[idx].term != entry.term:
                    self.log = self.log[:idx]
                    self.log.append(entry)
            else:
                self.log.append(entry)
        if entries:
            await self._persist_log()

        # Update commit index
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log) - 1)

        return {"term": self.current_term, "success": True}

    # ─── Internal Logic ────────────────────────────────────────────────────────

    async def _election_timer(self):
        while True:
            timeout = random.uniform(self.election_timeout_min, self.election_timeout_max)
            try:
                await asyncio.wait_for(
                    self._wait_for_reset(),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                if self.role != RaftRole.LEADER:
                    await self._start_election()

    async def _wait_for_reset(self):
        self._election_reset_event.clear()
        await self._election_reset_event.wait()

    def _reset_election_timer(self):
        self._election_reset_event.set()

    async def _start_election(self):
        self._elections_started += 1
        self.current_term += 1
        self.role = RaftRole.CANDIDATE
        self.voted_for = self.node_id
        self._votes_received = {self.node_id}
        await self._persist_state()
        self._reset_election_timer()
        self.logger.info(f'"Starting election term={self.current_term}"')

        last_log_index = len(self.log) - 1
        last_log_term = self.log[-1].term if self.log else 0

        payload = {
            "term": self.current_term,
            "candidate_id": self.node_id,
            "last_log_index": last_log_index,
            "last_log_term": last_log_term,
        }

        tasks = [self._send(peer, "request_vote", payload) for peer in self.peers]
        responses = await asyncio.gather(*tasks, return_exceptions=True)

        for resp in responses:
            if isinstance(resp, Exception) or resp is None:
                continue
            if resp.get("term", 0) > self.current_term:
                await self._become_follower(resp["term"])
                return
            if resp.get("vote_granted") and self.role == RaftRole.CANDIDATE:
                self._votes_received.add("peer")  # count vote
                if len(self._votes_received) > (len(self.peers) + 1) / 2:
                    await self._become_leader()
                    return

    async def _become_leader(self):
        self.role = RaftRole.LEADER
        self.leader_id = self.node_id
        self._leader_changes += 1
        self.logger.info(f'"Became leader for term={self.current_term}"')

        for peer in self.peers:
            self.next_index[peer] = len(self.log)
            self.match_index[peer] = -1

        asyncio.create_task(self._heartbeat_loop())

    async def _become_follower(self, term: int):
        self.role = RaftRole.FOLLOWER
        self.current_term = term
        self.voted_for = None
        await self._persist_state()
        self._reset_election_timer()

    async def _heartbeat_loop(self):
        while self.role == RaftRole.LEADER:
            await self._send_append_entries_to_all()
            await asyncio.sleep(self.heartbeat_interval)

    async def _send_append_entries_to_all(self):
        tasks = [self._send_append_entries(peer) for peer in self.peers]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _send_append_entries(self, peer: str):
        next_idx = self.next_index.get(peer, len(self.log))
        prev_log_index = next_idx - 1
        prev_log_term = self.log[prev_log_index].term if prev_log_index >= 0 and prev_log_index < len(self.log) else 0
        entries = [asdict(e) for e in self.log[next_idx:]]

        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev_log_index,
            "prev_log_term": prev_log_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        }

        resp = await self._send(peer, "append_entries", payload)
        if resp is None:
            return

        if resp.get("term", 0) > self.current_term:
            await self._become_follower(resp["term"])
            return

        if resp.get("success"):
            if entries:
                self.match_index[peer] = next_idx + len(entries) - 1
                self.next_index[peer] = self.match_index[peer] + 1
        else:
            self.next_index[peer] = max(0, next_idx - 1)

    async def _replicate_and_commit(self, entry_index: int) -> bool:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            await self._send_append_entries_to_all()
            replicated_count = 1  # self
            for peer in self.peers:
                if self.match_index.get(peer, -1) >= entry_index:
                    replicated_count += 1
            if replicated_count > (len(self.peers) + 1) / 2:
                self.commit_index = entry_index
                return True
            await asyncio.sleep(0.02)
        return False

    def _is_log_up_to_date(self, last_log_index: int, last_log_term: int) -> bool:
        if not self.log:
            return True
        my_last_term = self.log[-1].term
        my_last_index = len(self.log) - 1
        if last_log_term != my_last_term:
            return last_log_term > my_last_term
        return last_log_index >= my_last_index

    async def _apply_loop(self):
        while True:
            while self.last_applied < self.commit_index:
                self.last_applied += 1
                entry = self.log[self.last_applied]
                for cb in self._state_machine_callbacks:
                    try:
                        if asyncio.iscoroutinefunction(cb):
                            await cb(entry)
                        else:
                            cb(entry)
                    except Exception as e:
                        self.logger.error(f'"State machine callback error: {e}"')
            await asyncio.sleep(0.01)

    # ─── Persistence ───────────────────────────────────────────────────────────

    async def _persist_state(self):
        try:
            state = {"current_term": self.current_term, "voted_for": self.voted_for}
            await self._redis.set(f"raft:{self.node_id}:state", json.dumps(state))
        except Exception as e:
            self.logger.error(f'"Persist state error: {e}"')

    async def _persist_log(self):
        try:
            log_data = [asdict(e) for e in self.log]
            await self._redis.set(f"raft:{self.node_id}:log", json.dumps(log_data))
        except Exception as e:
            self.logger.error(f'"Persist log error: {e}"')

    async def _load_persistent_state(self):
        try:
            state_raw = await self._redis.get(f"raft:{self.node_id}:state")
            if state_raw:
                state = json.loads(state_raw)
                self.current_term = state.get("current_term", 0)
                self.voted_for = state.get("voted_for")

            log_raw = await self._redis.get(f"raft:{self.node_id}:log")
            if log_raw:
                log_data = json.loads(log_raw)
                self.log = [LogEntry(**e) for e in log_data]
        except Exception as e:
            self.logger.error(f'"Load persistent state error: {e}"')
