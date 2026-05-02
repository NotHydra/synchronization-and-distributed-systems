import asyncio
import hashlib
import json
import time
import uuid
import bisect
import logging
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

import redis.asyncio as aioredis
from aiohttp import web

from src.nodes.base_node import BaseNode
from src.communication.failure_detector import FailureDetector
from src.utils.config import NodeConfig


class MessageStatus(Enum):
    PENDING = "pending"
    DELIVERED = "delivered"
    ACKNOWLEDGED = "acknowledged"
    FAILED = "failed"
    DLQ = "dead_letter"


@dataclass
class Message:
    message_id: str
    topic: str
    payload: Any
    priority: int = 0
    created_at: float = field(default_factory=time.time)
    status: MessageStatus = MessageStatus.PENDING
    retry_count: int = 0
    delivered_at: Optional[float] = None
    consumer_id: Optional[str] = None
    consumer_group: Optional[str] = None


class ConsistentHashRing:
    """
    Consistent hash ring with virtual nodes.
    Uses SHA-256 for uniform distribution.
    """

    def __init__(self, vnodes: int = 150):
        self.vnodes = vnodes
        self._ring: List[int] = []          # sorted list of hash positions
        self._map: Dict[int, str] = {}      # hash position → node_url

    def add_node(self, node_url: str):
        for i in range(self.vnodes):
            key = f"{node_url}:vnode:{i}"
            h = self._hash(key)
            bisect.insort(self._ring, h)
            self._map[h] = node_url

    def remove_node(self, node_url: str):
        for i in range(self.vnodes):
            key = f"{node_url}:vnode:{i}"
            h = self._hash(key)
            if h in self._map:
                self._ring.remove(h)
                del self._map[h]

    def get_node(self, key: str) -> Optional[str]:
        if not self._ring:
            return None
        h = self._hash(key)
        idx = bisect.bisect_right(self._ring, h) % len(self._ring)
        return self._map[self._ring[idx]]

    def get_nodes(self) -> List[str]:
        return list(set(self._map.values()))

    def _hash(self, key: str) -> int:
        return int(hashlib.sha256(key.encode()).hexdigest(), 16) % (2 ** 32)

    def __len__(self) -> int:
        return len(set(self._map.values()))


class QueueNode(BaseNode):
    """
    Distributed Queue node using consistent hashing.
    Supports multiple producers/consumers, at-least-once delivery, and message persistence.
    """

    def __init__(self, config: NodeConfig):
        super().__init__(config)
        self._redis: Optional[aioredis.Redis] = None
        self._peers = config.queue_peers
        self._ring = ConsistentHashRing(vnodes=config.queue_vnodes)
        self._ack_timeout = config.queue_ack_timeout
        self._max_retries = config.queue_max_retries
        self._msg_ttl = config.queue_message_ttl

        self._failure_detector: Optional[FailureDetector] = None
        self._retry_task: Optional[asyncio.Task] = None
        self._rebalance_task: Optional[asyncio.Task] = None

        # Metrics
        self._m_published = self.metrics.counter("queue_published_total", "Messages published")
        self._m_consumed = self.metrics.counter("queue_consumed_total", "Messages consumed")
        self._m_acked = self.metrics.counter("queue_acked_total", "Messages acknowledged")
        self._m_dlq = self.metrics.counter("queue_dlq_total", "Messages moved to DLQ")
        self._m_pending = self.metrics.gauge("queue_pending", "Pending messages")

    def setup_routes(self, app: web.Application):
        app.router.add_post("/queue/publish", self._http_publish)
        app.router.add_post("/queue/consume", self._http_consume)
        app.router.add_post("/queue/ack", self._http_ack)
        app.router.add_get("/queue/status", self._http_status)
        app.router.add_get("/queue/metrics", self._http_metrics_json)
        app.router.add_get("/queue/ring", self._http_ring)

    async def on_start(self):
        redis_url = f"redis://{self.config.redis_host}:{self.config.redis_port}/{self.config.redis_db}"
        self._redis = await aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)

        # Build hash ring from all known peers (including self)
        self_url = f"http://{self.config.host}:{self.config.port}"
        all_nodes = list(set([self_url] + self._peers))
        for node_url in all_nodes:
            self._ring.add_node(node_url)

        # Setup failure detector
        self._failure_detector = FailureDetector(
            node_id=self.node_id,
            peers=self._peers,
            heartbeat_interval=2.0,
            failure_threshold=3,
            on_node_down=self._on_peer_down,
            on_node_up=self._on_peer_up,
        )
        await self._failure_detector.start()

        self._retry_task = asyncio.create_task(self._retry_loop())
        self.logger.info('"QueueNode started"')

    async def on_stop(self):
        if self._retry_task:
            self._retry_task.cancel()
        if self._failure_detector:
            await self._failure_detector.stop()
        if self._redis:
            await self._redis.aclose()

    # ─── HTTP Handlers ─────────────────────────────────────────────────────────

    async def _http_publish(self, request: web.Request) -> web.Response:
        data = await request.json()
        topic = data.get("topic")
        payload = data.get("payload")
        message_id = data.get("message_id", str(uuid.uuid4()))
        priority = int(data.get("priority", 0))

        if not topic or payload is None:
            return web.json_response({"error": "topic and payload required"}, status=400)

        result = await self._publish(message_id, topic, payload, priority)
        return web.json_response(result)

    async def _http_consume(self, request: web.Request) -> web.Response:
        data = await request.json()
        topic = data.get("topic")
        consumer_group = data.get("consumer_group", "default")
        consumer_id = data.get("consumer_id")

        if not topic or not consumer_id:
            return web.json_response({"error": "topic and consumer_id required"}, status=400)

        result = await self._consume(topic, consumer_group, consumer_id)
        return web.json_response(result)

    async def _http_ack(self, request: web.Request) -> web.Response:
        data = await request.json()
        message_id = data.get("message_id")
        consumer_id = data.get("consumer_id")

        if not message_id or not consumer_id:
            return web.json_response({"error": "message_id and consumer_id required"}, status=400)

        result = await self._acknowledge(message_id, consumer_id)
        return web.json_response(result)

    async def _http_status(self, request: web.Request) -> web.Response:
        topic = request.rel_url.query.get("topic", "")
        count = await self._redis.llen(f"queue:{topic}:pending") if self._redis else 0
        dlq_count = await self._redis.llen(f"queue:{topic}:dlq") if self._redis else 0
        return web.json_response({
            "topic": topic,
            "pending": count,
            "dlq": dlq_count,
            "node_id": self.node_id,
        })

    async def _http_metrics_json(self, request: web.Request) -> web.Response:
        return web.json_response(self.metrics.snapshot())

    async def _http_ring(self, request: web.Request) -> web.Response:
        return web.json_response({
            "nodes": self._ring.get_nodes(),
            "total_nodes": len(self._ring),
            "vnodes_per_node": self.config.queue_vnodes,
        })

    # ─── Queue Logic ───────────────────────────────────────────────────────────

    async def _publish(
        self, message_id: str, topic: str, payload: Any, priority: int = 0
    ) -> Dict[str, Any]:
        # Route to responsible node based on consistent hash
        target_node = self._ring.get_node(message_id)
        self_url = f"http://{self.config.host}:{self.config.port}"

        if target_node and target_node != self_url:
            # Forward to responsible node
            result = await self.send_message(target_node, "queue_store", {
                "message_id": message_id,
                "topic": topic,
                "payload": payload,
                "priority": priority,
            })
            if result:
                self._m_published.inc()
                return result
            # Fallback to self if target is down

        return await self._store_message(message_id, topic, payload, priority)

    async def _store_message(
        self, message_id: str, topic: str, payload: Any, priority: int
    ) -> Dict[str, Any]:
        msg = Message(
            message_id=message_id,
            topic=topic,
            payload=payload,
            priority=priority,
        )
        msg_data = {
            "message_id": msg.message_id,
            "topic": msg.topic,
            "payload": msg.payload,
            "priority": msg.priority,
            "created_at": msg.created_at,
            "status": msg.status.value,
            "retry_count": msg.retry_count,
        }

        # Store message data
        key = f"queue:msg:{message_id}"
        await self._redis.hset(key, mapping={k: json.dumps(v) for k, v in msg_data.items()})
        await self._redis.expire(key, self._msg_ttl)

        # Add to topic queue (sorted by priority + timestamp)
        score = priority * -1e10 + msg.created_at  # higher priority = lower score = polled first
        await self._redis.zadd(f"queue:{topic}:pending", {message_id: score})

        self._m_published.inc()
        self._m_pending.inc()
        self.logger.info(f'"Message {message_id} stored for topic={topic}"')
        return {"success": True, "message_id": message_id, "node": self.node_id}

    async def _consume(
        self, topic: str, consumer_group: str, consumer_id: str
    ) -> Dict[str, Any]:
        # Get pending message with highest priority (lowest score)
        results = await self._redis.zrange(f"queue:{topic}:pending", 0, 0, withscores=True)
        if not results:
            return {"success": False, "message": None, "reason": "no_messages"}

        message_id = results[0][0]

        # Move from pending to in-flight atomically
        pipe = self._redis.pipeline()
        pipe.zrem(f"queue:{topic}:pending", message_id)
        pipe.zadd(f"queue:{topic}:inflight:{consumer_group}", {message_id: time.time()})
        await pipe.execute()

        # Update message state
        key = f"queue:msg:{message_id}"
        await self._redis.hset(key, mapping={
            "status": json.dumps(MessageStatus.DELIVERED.value),
            "delivered_at": json.dumps(time.time()),
            "consumer_id": json.dumps(consumer_id),
            "consumer_group": json.dumps(consumer_group),
        })

        # Fetch message data
        raw = await self._redis.hgetall(key)
        if not raw:
            return {"success": False, "reason": "message_not_found"}

        msg_data = {k: json.loads(v) for k, v in raw.items()}
        self._m_consumed.inc()
        self._m_pending.dec()
        return {"success": True, "message": msg_data}

    async def _acknowledge(self, message_id: str, consumer_id: str) -> Dict[str, Any]:
        key = f"queue:msg:{message_id}"
        raw = await self._redis.hgetall(key)
        if not raw:
            return {"success": False, "error": "message_not_found"}

        msg_data = {k: json.loads(v) for k, v in raw.items()}
        stored_consumer = msg_data.get("consumer_id")
        if stored_consumer and stored_consumer != consumer_id:
            return {"success": False, "error": "not_consumer_of_message"}

        topic = msg_data.get("topic", "")
        consumer_group = msg_data.get("consumer_group", "default")

        # Remove from inflight
        await self._redis.zrem(f"queue:{topic}:inflight:{consumer_group}", message_id)
        await self._redis.hset(key, mapping={"status": json.dumps(MessageStatus.ACKNOWLEDGED.value)})

        self._m_acked.inc()
        self.logger.info(f'"Message {message_id} acknowledged by {consumer_id}"')
        return {"success": True, "message_id": message_id}

    # ─── Retry Loop (at-least-once guarantee) ─────────────────────────────────

    async def _retry_loop(self):
        while True:
            await asyncio.sleep(10.0)
            try:
                await self._check_inflight_timeouts()
            except Exception as e:
                self.logger.error(f'"Retry loop error: {e}"')

    async def _check_inflight_timeouts(self):
        now = time.time()
        deadline = now - self._ack_timeout

        # Scan all inflight sets
        pattern = "queue:*:inflight:*"
        cursor = 0
        while True:
            cursor, keys = await self._redis.scan(cursor, match=pattern, count=100)
            for inflight_key in keys:
                # Get messages delivered before deadline
                old_msgs = await self._redis.zrangebyscore(inflight_key, 0, deadline, withscores=True)
                for msg_id, delivered_at in old_msgs:
                    await self._handle_unacked(msg_id, inflight_key)
            if cursor == 0:
                break

    async def _handle_unacked(self, message_id: str, inflight_key: str):
        key = f"queue:msg:{message_id}"
        raw = await self._redis.hgetall(key)
        if not raw:
            await self._redis.zrem(inflight_key, message_id)
            return

        msg_data = {k: json.loads(v) for k, v in raw.items()}
        retry_count = msg_data.get("retry_count", 0) + 1
        topic = msg_data.get("topic", "")

        if retry_count > self._max_retries:
            # Move to DLQ
            await self._redis.zrem(inflight_key, message_id)
            await self._redis.rpush(f"queue:{topic}:dlq", message_id)
            await self._redis.hset(key, mapping={
                "status": json.dumps(MessageStatus.DLQ.value),
                "retry_count": json.dumps(retry_count),
            })
            self._m_dlq.inc()
            self.logger.warning(f'"Message {message_id} moved to DLQ after {retry_count} retries"')
        else:
            # Re-queue
            await self._redis.zrem(inflight_key, message_id)
            score = float(msg_data.get("priority", 0)) * -1e10 + time.time()
            await self._redis.zadd(f"queue:{topic}:pending", {message_id: score})
            await self._redis.hset(key, mapping={
                "status": json.dumps(MessageStatus.PENDING.value),
                "retry_count": json.dumps(retry_count),
                "consumer_id": json.dumps(None),
            })
            self._m_pending.inc()
            self.logger.info(f'"Message {message_id} re-queued, retry={retry_count}"')

    # ─── Peer Events ───────────────────────────────────────────────────────────

    async def _on_peer_down(self, peer_url: str):
        self.logger.warning(f'"Peer {peer_url} is down, rebalancing ring"')
        self._ring.remove_node(peer_url)

    async def _on_peer_up(self, peer_url: str):
        self.logger.info(f'"Peer {peer_url} is back up, adding to ring"')
        self._ring.add_node(peer_url)

    # ─── Message Handling ──────────────────────────────────────────────────────

    async def handle_message(self, msg_type: str, sender: str, payload: Dict) -> Optional[Dict]:
        if msg_type == "queue_store":
            return await self._store_message(
                payload["message_id"],
                payload["topic"],
                payload["payload"],
                payload.get("priority", 0),
            )
        if msg_type == "queue_rebalance":
            # Accept ownership of messages during rebalancing
            for msg in payload.get("messages", []):
                await self._store_message(
                    msg["message_id"], msg["topic"], msg["payload"], msg.get("priority", 0)
                )
            return {"success": True}
        return {"error": f"unknown: {msg_type}"}
