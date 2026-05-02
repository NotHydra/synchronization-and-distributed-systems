import asyncio
import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Callable

from aiohttp import web

from src.nodes.base_node import BaseNode
from src.utils.config import NodeConfig


class PBFTPhase(Enum):
    IDLE = "idle"
    PRE_PREPARE = "pre_prepare"
    PREPARE = "prepare"
    COMMIT = "commit"
    REPLY = "reply"


@dataclass
class PBFTMessage:
    msg_type: str       # PRE-PREPARE | PREPARE | COMMIT | VIEW-CHANGE | NEW-VIEW
    view: int
    seq_num: int
    digest: str
    node_id: str
    payload: Optional[Dict] = None
    timestamp: float = field(default_factory=time.time)


@dataclass
class RequestContext:
    request_id: str
    client_id: str
    operation: str
    data: Any
    timestamp: float = field(default_factory=time.time)
    result: Optional[Any] = None


@dataclass
class PBFTLog:
    seq_num: int
    view: int
    request: Optional[RequestContext] = None
    digest: str = ""
    prepares: Dict[str, PBFTMessage] = field(default_factory=dict)   # node_id → msg
    commits: Dict[str, PBFTMessage] = field(default_factory=dict)    # node_id → msg
    phase: PBFTPhase = PBFTPhase.IDLE
    committed: bool = False
    result: Optional[Any] = None


def compute_digest(data: Any) -> str:
    raw = json.dumps(data, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


class PBFTNode(BaseNode):
    """
    PBFT (Practical Byzantine Fault Tolerance) consensus implementation.

    Configuration: n=4 nodes, f=1 (tolerates 1 Byzantine faulty node).
    Formula: n ≥ 3f + 1 → 4 ≥ 3(1) + 1 ✓

    3-Phase Protocol:
      PRE-PREPARE → PREPARE → COMMIT → REPLY

    View Change is triggered on timeout with no progress.
    Byzantine simulation: one node can be configured to send conflicting messages.
    """

    def __init__(self, config: NodeConfig, byzantine: bool = False):
        super().__init__(config)
        self._peers = config.pbft_peers
        # Maintain order while removing duplicates (use dict to preserve insertion order)
        self_url = f"http://{config.host}:{config.port}"
        self._all_nodes = list(dict.fromkeys([self_url] + self._peers))
        self._n = len(self._all_nodes)                  # total nodes
        self._f = (self._n - 1) // 3                    # max faulty nodes
        self._quorum = 2 * self._f + 1                  # 2f+1

        self.byzantine = byzantine                       # simulate Byzantine behavior
        self.current_view: int = 0
        self.seq_counter: int = 0
        self._log: Dict[int, PBFTLog] = {}              # seq_num → PBFTLog
        self._pending_requests: List[RequestContext] = []
        self._executing: Set[int] = set()

        # View change state
        self._view_change_votes: Dict[int, Set[str]] = {}  # view → set of senders
        self._view_change_task: Optional[asyncio.Task] = None
        self._last_commit_time: float = time.time()
        self._view_change_timeout = 5.0

        # State machine callbacks
        self._execute_callbacks: List[Callable] = []

        # Metrics
        self._m_requests = self.metrics.counter("pbft_requests_total", "Total PBFT requests")
        self._m_committed = self.metrics.counter("pbft_committed_total", "Total committed")
        self._m_view_changes = self.metrics.counter("pbft_view_changes_total", "View changes")
        self._m_byzantine_detected = self.metrics.counter("pbft_byzantine_detected", "Byzantine detections")

    def on_execute(self, callback: Callable):
        self._execute_callbacks.append(callback)

    def is_primary(self) -> bool:
        primary_idx = self.current_view % self._n
        return self._all_nodes[primary_idx] == f"http://{self.config.host}:{self.config.port}"

    def primary_url(self) -> str:
        return self._all_nodes[self.current_view % self._n]

    def setup_routes(self, app: web.Application):
        app.router.add_post("/pbft/request", self._http_request)
        app.router.add_get("/pbft/status", self._http_status)
        app.router.add_get("/pbft/log", self._http_log)

    async def on_start(self):
        self._view_change_task = asyncio.create_task(self._view_change_monitor())
        self.logger.info(
            f'"PBFTNode started: n={self._n}, f={self._f}, quorum={self._quorum}, '
            f'primary={self.is_primary()}, byzantine={self.byzantine}"'
        )

    async def on_stop(self):
        if self._view_change_task:
            self._view_change_task.cancel()

    # ─── HTTP Handlers ─────────────────────────────────────────────────────────

    async def _http_request(self, request: web.Request) -> web.Response:
        data = await request.json()
        client_id = data.get("client_id", "anonymous")
        operation = data.get("operation", "noop")
        payload = data.get("data")
        request_id = data.get("request_id", str(uuid.uuid4()))

        ctx = RequestContext(
            request_id=request_id,
            client_id=client_id,
            operation=operation,
            data=payload,
        )
        result = await self.submit_request(ctx)
        return web.json_response(result)

    async def _http_status(self, request: web.Request) -> web.Response:
        return web.json_response({
            "node_id": self.node_id,
            "view": self.current_view,
            "is_primary": self.is_primary(),
            "primary_url": self.primary_url(),
            "n": self._n,
            "f": self._f,
            "quorum": self._quorum,
            "byzantine": self.byzantine,
            "committed_count": sum(1 for e in self._log.values() if e.committed),
            "pending_requests": len(self._pending_requests),
        })

    async def _http_log(self, request: web.Request) -> web.Response:
        log_summary = []
        for seq, entry in sorted(self._log.items()):
            log_summary.append({
                "seq_num": seq,
                "view": entry.view,
                "phase": entry.phase.value,
                "committed": entry.committed,
                "digest": entry.digest[:16] + "...",
                "prepares": len(entry.prepares),
                "commits": len(entry.commits),
                "operation": entry.request.operation if entry.request else None,
            })
        return web.json_response({"log": log_summary, "length": len(log_summary)})

    # ─── PBFT Protocol ─────────────────────────────────────────────────────────

    async def submit_request(self, ctx: RequestContext) -> Dict[str, Any]:
        """Client submits a request. Non-primary nodes forward to primary."""
        self._m_requests.inc()

        if not self.is_primary():
            # Forward to primary
            primary = self.primary_url()
            result = await self.send_message(primary, "pbft_client_request", {
                "request_id": ctx.request_id,
                "client_id": ctx.client_id,
                "operation": ctx.operation,
                "data": ctx.data,
                "timestamp": ctx.timestamp,
            })
            if result:
                return result
            return {"success": False, "error": "primary_unreachable"}

        # Primary: start PRE-PREPARE phase
        return await self._pre_prepare(ctx)

    async def _pre_prepare(self, ctx: RequestContext) -> Dict[str, Any]:
        self.seq_counter += 1
        seq_num = self.seq_counter
        digest = compute_digest({"operation": ctx.operation, "data": ctx.data, "request_id": ctx.request_id})

        log_entry = PBFTLog(seq_num=seq_num, view=self.current_view, request=ctx, digest=digest)
        log_entry.phase = PBFTPhase.PRE_PREPARE
        self._log[seq_num] = log_entry

        self.logger.info(f'"PRE-PREPARE seq={seq_num} digest={digest[:16]}..."')

        # Broadcast PRE-PREPARE to all replicas
        msg = {
            "msg_type": "PRE-PREPARE",
            "view": self.current_view,
            "seq_num": seq_num,
            "digest": digest,
            "node_id": self.node_id,
            "request": {
                "request_id": ctx.request_id,
                "client_id": ctx.client_id,
                "operation": ctx.operation,
                "data": ctx.data,
            },
        }

        # Byzantine: send different digests to different replicas
        if self.byzantine:
            for i, peer in enumerate(self._peers):
                fake_digest = digest if i % 2 == 0 else compute_digest({"malicious": True, "seq": seq_num})
                fake_msg = dict(msg, digest=fake_digest)
                asyncio.create_task(self.send_message(peer, "pbft_pre_prepare", fake_msg))
        else:
            for peer in self._peers:
                asyncio.create_task(self.send_message(peer, "pbft_pre_prepare", msg))

        # Wait for enough commits
        return await self._wait_for_commit(seq_num, timeout=10.0)

    async def _handle_pre_prepare(self, sender: str, payload: Dict):
        view = payload["view"]
        seq_num = payload["seq_num"]
        digest = payload["digest"]
        request_data = payload.get("request", {})

        if view != self.current_view:
            self.logger.warning(f'"PRE-PREPARE wrong view: expected={self.current_view} got={view}"')
            return

        # Verify digest
        expected_digest = compute_digest({
            "operation": request_data.get("operation"),
            "data": request_data.get("data"),
            "request_id": request_data.get("request_id"),
        })
        if expected_digest != digest:
            self.logger.warning(f'"PRE-PREPARE digest mismatch! Byzantine primary detected seq={seq_num}"')
            self._m_byzantine_detected.inc()
            return

        if seq_num not in self._log:
            ctx = RequestContext(
                request_id=request_data.get("request_id", ""),
                client_id=request_data.get("client_id", ""),
                operation=request_data.get("operation", ""),
                data=request_data.get("data"),
            )
            self._log[seq_num] = PBFTLog(
                seq_num=seq_num, view=view, request=ctx, digest=digest,
                phase=PBFTPhase.PRE_PREPARE,
            )

        # Broadcast PREPARE
        prepare_msg = {
            "msg_type": "PREPARE",
            "view": view,
            "seq_num": seq_num,
            "digest": digest,
            "node_id": self.node_id,
        }

        if self.byzantine:
            # Byzantine: send conflicting prepare to half the nodes
            for i, peer in enumerate(self._peers + [self.primary_url()]):
                if peer == f"http://{self.config.host}:{self.config.port}":
                    continue
                fake = dict(prepare_msg)
                if i % 2 != 0:
                    fake["digest"] = compute_digest({"malicious": True})
                asyncio.create_task(self.send_message(peer, "pbft_prepare", fake))
        else:
            for peer in self._peers + [self.primary_url()]:
                if peer != f"http://{self.config.host}:{self.config.port}":
                    asyncio.create_task(self.send_message(peer, "pbft_prepare", prepare_msg))

        self.logger.debug(f'"Sent PREPARE for seq={seq_num}"')

    async def _handle_prepare(self, sender: str, payload: Dict):
        seq_num = payload["seq_num"]
        view = payload["view"]
        digest = payload["digest"]

        if view != self.current_view:
            return

        entry = self._log.get(seq_num)
        if not entry:
            return

        # Reject if digest doesn't match our record
        if entry.digest and entry.digest != digest:
            self.logger.warning(f'"PREPARE digest mismatch from {sender} seq={seq_num} — Byzantine?"')
            self._m_byzantine_detected.inc()
            return

        entry.prepares[sender] = PBFTMessage(
            msg_type="PREPARE", view=view, seq_num=seq_num, digest=digest, node_id=sender
        )

        # Check if we have 2f PREPARE messages (quorum - 1, since primary doesn't send prepare)
        if len(entry.prepares) >= self._quorum - 1 and entry.phase == PBFTPhase.PRE_PREPARE:
            entry.phase = PBFTPhase.PREPARE
            self.logger.info(f'"Prepared seq={seq_num} ({len(entry.prepares)} prepares)"')
            await self._send_commit(seq_num, view, digest)

    async def _send_commit(self, seq_num: int, view: int, digest: str):
        commit_msg = {
            "msg_type": "COMMIT",
            "view": view,
            "seq_num": seq_num,
            "digest": digest,
            "node_id": self.node_id,
        }
        all_peers = self._peers + ([self.primary_url()] if not self.is_primary() else [])
        for peer in all_peers:
            if peer != f"http://{self.config.host}:{self.config.port}":
                asyncio.create_task(self.send_message(peer, "pbft_commit", commit_msg))
        # Record own commit
        entry = self._log.get(seq_num)
        if entry:
            entry.commits[self.node_id] = PBFTMessage(
                msg_type="COMMIT", view=view, seq_num=seq_num, digest=digest, node_id=self.node_id
            )

    async def _handle_commit(self, sender: str, payload: Dict):
        seq_num = payload["seq_num"]
        view = payload["view"]
        digest = payload["digest"]

        if view != self.current_view:
            return

        entry = self._log.get(seq_num)
        if not entry:
            return

        if entry.digest and entry.digest != digest:
            self.logger.warning(f'"COMMIT digest mismatch from {sender} seq={seq_num}"')
            self._m_byzantine_detected.inc()
            return

        entry.commits[sender] = PBFTMessage(
            msg_type="COMMIT", view=view, seq_num=seq_num, digest=digest, node_id=sender
        )

        # Execute if we have 2f+1 commits and not yet committed
        if len(entry.commits) >= self._quorum and not entry.committed and seq_num not in self._executing:
            self._executing.add(seq_num)
            entry.committed = True
            entry.phase = PBFTPhase.REPLY
            self._last_commit_time = time.time()
            self._m_committed.inc()
            self.logger.info(f'"Committed seq={seq_num} ({len(entry.commits)} commits)"')

            # Execute state machine
            result = await self._execute(entry)
            entry.result = result
            if entry.request:
                entry.request.result = result

    async def _execute(self, entry: PBFTLog) -> Any:
        if not entry.request:
            return None
        result = {"executed": True, "operation": entry.request.operation, "seq_num": entry.seq_num}
        for cb in self._execute_callbacks:
            try:
                if asyncio.iscoroutinefunction(cb):
                    r = await cb(entry.request)
                else:
                    r = cb(entry.request)
                if r is not None:
                    result["data"] = r
            except Exception as e:
                self.logger.error(f'"Execute callback error: {e}"')
        return result

    async def _wait_for_commit(self, seq_num: int, timeout: float = 10.0) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            entry = self._log.get(seq_num)
            if entry and entry.committed:
                return {
                    "success": True,
                    "seq_num": seq_num,
                    "view": self.current_view,
                    "result": entry.result,
                }
            await asyncio.sleep(0.05)
        return {"success": False, "error": "pbft_timeout", "seq_num": seq_num}

    # ─── View Change ───────────────────────────────────────────────────────────

    async def _view_change_monitor(self):
        while True:
            await asyncio.sleep(1.0)
            if not self.is_primary():
                elapsed = time.time() - self._last_commit_time
                if elapsed > self._view_change_timeout and self._pending_requests:
                    await self._trigger_view_change()

    async def _trigger_view_change(self):
        new_view = self.current_view + 1
        self.logger.warning(f'"Triggering view change: {self.current_view} → {new_view}"')
        self._m_view_changes.inc()

        msg = {
            "new_view": new_view,
            "node_id": self.node_id,
            "last_seq": max(self._log.keys()) if self._log else 0,
        }
        for peer in self._peers:
            asyncio.create_task(self.send_message(peer, "pbft_view_change", msg))

    async def _handle_view_change(self, sender: str, payload: Dict):
        new_view = payload["new_view"]
        if new_view not in self._view_change_votes:
            self._view_change_votes[new_view] = set()
        self._view_change_votes[new_view].add(sender)

        if len(self._view_change_votes[new_view]) >= self._quorum:
            self.current_view = new_view
            self.logger.info(f'"View changed to {new_view}"')
            if self.is_primary():
                new_view_msg = {"new_view": new_view, "node_id": self.node_id}
                for peer in self._peers:
                    asyncio.create_task(self.send_message(peer, "pbft_new_view", new_view_msg))

    async def _handle_new_view(self, sender: str, payload: Dict):
        new_view = payload["new_view"]
        if new_view > self.current_view:
            self.current_view = new_view
            self._last_commit_time = time.time()
            self.logger.info(f'"Accepted new view {new_view} from {sender}"')

    # ─── Message Dispatch ──────────────────────────────────────────────────────

    async def handle_message(self, msg_type: str, sender: str, payload: Dict) -> Optional[Dict]:
        if msg_type == "pbft_client_request":
            ctx = RequestContext(
                request_id=payload.get("request_id", str(uuid.uuid4())),
                client_id=payload.get("client_id", ""),
                operation=payload.get("operation", ""),
                data=payload.get("data"),
                timestamp=payload.get("timestamp", time.time()),
            )
            if self.is_primary():
                asyncio.create_task(self._pre_prepare(ctx))
            return {"status": "forwarded_to_primary"}

        if msg_type == "pbft_pre_prepare":
            asyncio.create_task(self._handle_pre_prepare(sender, payload))
            return {"status": "ok"}

        if msg_type == "pbft_prepare":
            asyncio.create_task(self._handle_prepare(sender, payload))
            return {"status": "ok"}

        if msg_type == "pbft_commit":
            asyncio.create_task(self._handle_commit(sender, payload))
            return {"status": "ok"}

        if msg_type == "pbft_view_change":
            asyncio.create_task(self._handle_view_change(sender, payload))
            return {"status": "ok"}

        if msg_type == "pbft_new_view":
            asyncio.create_task(self._handle_new_view(sender, payload))
            return {"status": "ok"}

        return {"error": f"unknown: {msg_type}"}
