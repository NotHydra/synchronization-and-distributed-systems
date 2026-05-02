import asyncio
import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from src.nodes.queue_node import ConsistentHashRing, QueueNode, MessageStatus
from src.utils.config import NodeConfig


# ─── ConsistentHashRing Tests ─────────────────────────────────────────────────

def test_ring_single_node():
    ring = ConsistentHashRing(vnodes=10)
    ring.add_node("http://node-1:8011")
    assert ring.get_node("any-key") == "http://node-1:8011"


def test_ring_distributes_keys():
    ring = ConsistentHashRing(vnodes=100)
    nodes = ["http://node-1:8011", "http://node-2:8011", "http://node-3:8011"]
    for n in nodes:
        ring.add_node(n)

    # Check all keys resolve to one of the nodes
    for i in range(100):
        result = ring.get_node(f"key-{i}")
        assert result in nodes


def test_ring_node_removal():
    ring = ConsistentHashRing(vnodes=50)
    ring.add_node("http://node-1:8011")
    ring.add_node("http://node-2:8011")
    ring.remove_node("http://node-2:8011")

    # After removal, all keys should go to node-1
    for i in range(20):
        assert ring.get_node(f"key-{i}") == "http://node-1:8011"


def test_ring_consistent_routing():
    ring = ConsistentHashRing(vnodes=100)
    ring.add_node("http://node-1:8011")
    ring.add_node("http://node-2:8011")
    ring.add_node("http://node-3:8011")

    # Same key always maps to same node
    first = ring.get_node("my-fixed-key")
    for _ in range(10):
        assert ring.get_node("my-fixed-key") == first


def test_ring_empty_returns_none():
    ring = ConsistentHashRing(vnodes=10)
    assert ring.get_node("any-key") is None


def test_ring_get_nodes():
    ring = ConsistentHashRing(vnodes=10)
    ring.add_node("http://node-1:8011")
    ring.add_node("http://node-2:8011")
    assert set(ring.get_nodes()) == {"http://node-1:8011", "http://node-2:8011"}


def test_ring_len():
    ring = ConsistentHashRing(vnodes=10)
    ring.add_node("http://node-1:8011")
    ring.add_node("http://node-2:8011")
    assert len(ring) == 2


def test_ring_redistribution_on_node_add():
    ring = ConsistentHashRing(vnodes=150)
    ring.add_node("http://node-1:8011")
    ring.add_node("http://node-2:8011")

    # Track routing before adding node
    keys = [f"msg-{i}" for i in range(200)]
    before = {k: ring.get_node(k) for k in keys}

    ring.add_node("http://node-3:8011")
    after = {k: ring.get_node(k) for k in keys}

    # Some keys should be remapped, but not all (consistent hashing property)
    remapped = sum(1 for k in keys if before[k] != after[k])
    assert remapped > 0
    assert remapped < len(keys)


# ─── QueueNode Store/Consume Tests ────────────────────────────────────────────

def make_queue_config(node_id: str = "queue-1") -> NodeConfig:
    cfg = NodeConfig()
    cfg.node_id = node_id
    cfg.host = "localhost"
    cfg.port = 8011
    cfg.queue_peers = []
    cfg.redis_host = "localhost"
    cfg.redis_port = 6379
    cfg.queue_ack_timeout = 30
    cfg.queue_max_retries = 3
    cfg.queue_message_ttl = 3600
    cfg.queue_vnodes = 50
    return cfg


def make_redis_mock(existing_msg=None):
    mock = AsyncMock()
    mock.hset.return_value = 1
    mock.expire.return_value = True
    mock.zadd.return_value = 1
    mock.zrange.return_value = [("msg-1", 0.0)] if existing_msg else []
    mock.zrem.return_value = 1
    mock.hgetall.return_value = {
        "message_id": json.dumps("msg-1"),
        "topic": json.dumps("test-topic"),
        "payload": json.dumps({"data": "hello"}),
        "priority": json.dumps(0),
        "created_at": json.dumps(1000.0),
        "status": json.dumps("pending"),
        "retry_count": json.dumps(0),
    } if existing_msg else {}
    pipeline_mock = MagicMock()
    pipeline_mock.zrem = MagicMock(return_value=pipeline_mock)
    pipeline_mock.zadd = MagicMock(return_value=pipeline_mock)
    pipeline_mock.execute = AsyncMock(return_value=[1, 1])
    mock.pipeline = MagicMock(return_value=pipeline_mock)
    return mock


@pytest.mark.asyncio
async def test_store_message():
    cfg = make_queue_config()
    node = QueueNode(cfg)
    node._redis = make_redis_mock()

    result = await node._store_message("msg-123", "test-topic", {"hello": "world"}, 0)

    assert result["success"] is True
    assert result["message_id"] == "msg-123"
    node._redis.hset.assert_called_once()
    node._redis.zadd.assert_called_once()


@pytest.mark.asyncio
async def test_consume_no_messages():
    cfg = make_queue_config()
    node = QueueNode(cfg)
    node._redis = make_redis_mock(existing_msg=False)

    result = await node._consume("empty-topic", "group-1", "consumer-1")
    assert result["success"] is False
    assert result["reason"] == "no_messages"


@pytest.mark.asyncio
async def test_consume_returns_message():
    cfg = make_queue_config()
    node = QueueNode(cfg)
    node._redis = make_redis_mock(existing_msg=True)

    result = await node._consume("test-topic", "group-1", "consumer-1")
    assert result["success"] is True
    assert result["message"] is not None


@pytest.mark.asyncio
async def test_acknowledge_message():
    cfg = make_queue_config()
    node = QueueNode(cfg)
    redis = make_redis_mock(existing_msg=True)
    # Override hgetall for ack test
    redis.hgetall.return_value = {
        "message_id": json.dumps("msg-1"),
        "topic": json.dumps("test-topic"),
        "status": json.dumps("delivered"),
        "consumer_id": json.dumps("consumer-1"),
        "consumer_group": json.dumps("group-1"),
    }
    node._redis = redis

    result = await node._acknowledge("msg-1", "consumer-1")
    assert result["success"] is True


@pytest.mark.asyncio
async def test_acknowledge_wrong_consumer():
    cfg = make_queue_config()
    node = QueueNode(cfg)
    redis = AsyncMock()
    redis.hgetall.return_value = {
        "message_id": json.dumps("msg-1"),
        "topic": json.dumps("test-topic"),
        "status": json.dumps("delivered"),
        "consumer_id": json.dumps("consumer-1"),
        "consumer_group": json.dumps("group-1"),
    }
    node._redis = redis

    result = await node._acknowledge("msg-1", "other-consumer")
    assert result["success"] is False
    assert result["error"] == "not_consumer_of_message"
