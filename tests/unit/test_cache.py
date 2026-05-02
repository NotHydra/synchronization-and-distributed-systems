import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock

from src.nodes.cache_node import (
    MESIProtocol, MESIState, LRUCache, CacheLine, CacheNode
)
from src.utils.config import NodeConfig


# ─── LRUCache Tests ───────────────────────────────────────────────────────────

def test_lru_put_and_get():
    cache = LRUCache(capacity=3)
    line = CacheLine(key="k1", value="v1", state=MESIState.EXCLUSIVE)
    cache.put("k1", line)
    assert cache.get("k1") is not None
    assert cache.get("k1").value == "v1"


def test_lru_evicts_lru_item():
    cache = LRUCache(capacity=2)
    for k in ["k1", "k2"]:
        cache.put(k, CacheLine(key=k, value=k, state=MESIState.EXCLUSIVE))

    # Access k1, making k2 the LRU
    cache.get("k1")
    evicted = cache.put("k3", CacheLine(key="k3", value="v3", state=MESIState.EXCLUSIVE))
    assert evicted == "k2"
    assert cache.get("k2") is None
    assert cache.get("k1") is not None


def test_lru_remove():
    cache = LRUCache(capacity=3)
    cache.put("k1", CacheLine(key="k1", value="v1", state=MESIState.EXCLUSIVE))
    removed = cache.remove("k1")
    assert removed is not None
    assert cache.get("k1") is None


def test_lru_invalidate():
    cache = LRUCache(capacity=3)
    line = CacheLine(key="k1", value="v1", state=MESIState.SHARED)
    cache.put("k1", line)
    cache.invalidate("k1")
    result = cache.get("k1")
    assert result.state == MESIState.INVALID


def test_lru_capacity():
    cache = LRUCache(capacity=5)
    for i in range(5):
        cache.put(f"k{i}", CacheLine(key=f"k{i}", value=i, state=MESIState.EXCLUSIVE))
    assert len(cache) == 5


# ─── MESIProtocol Tests ───────────────────────────────────────────────────────

def make_protocol(node_id="node-1", peers=None):
    redis = AsyncMock()
    redis.get.return_value = None
    redis.set.return_value = True
    redis.expire.return_value = True
    redis.delete.return_value = True

    send = AsyncMock(return_value={"has_data": False})

    protocol = MESIProtocol(
        node_id=node_id,
        peers=peers or [],
        send_fn=send,
        redis_client=redis,
        capacity=100,
    )
    return protocol, send, redis


@pytest.mark.asyncio
async def test_write_miss_stores_in_cache():
    proto, send, redis = make_protocol()
    await proto.write("mykey", "myvalue")
    line = proto._cache.get("mykey")
    assert line is not None
    assert line.value == "myvalue"
    assert line.state == MESIState.MODIFIED


@pytest.mark.asyncio
async def test_write_hit_exclusive_upgrades_to_modified():
    proto, send, redis = make_protocol()
    proto._cache.put("k", CacheLine(key="k", value="old", state=MESIState.EXCLUSIVE))
    await proto.write("k", "new")
    line = proto._cache.get("k")
    assert line.state == MESIState.MODIFIED
    assert line.value == "new"


@pytest.mark.asyncio
async def test_write_hit_shared_broadcasts_rdx():
    proto, send, redis = make_protocol(peers=["http://node-2:8021"])
    proto._cache.put("k", CacheLine(key="k", value="old", state=MESIState.SHARED))
    await proto.write("k", "new")
    # BusRdX should have been sent
    assert send.called
    line = proto._cache.get("k")
    assert line.state == MESIState.MODIFIED


@pytest.mark.asyncio
async def test_read_hit_returns_cached():
    proto, send, redis = make_protocol()
    proto._cache.put("k", CacheLine(key="k", value="cached_val", state=MESIState.EXCLUSIVE))
    value, state = await proto.read("k")
    assert value == "cached_val"
    assert state == MESIState.EXCLUSIVE
    assert proto.hits == 1
    assert proto.misses == 0


@pytest.mark.asyncio
async def test_read_miss_fetches_from_redis():
    proto, send, redis = make_protocol()
    import json
    redis.get.return_value = json.dumps("from_redis")
    value, state = await proto.read("missing_key")
    assert value == "from_redis"
    assert state == MESIState.EXCLUSIVE
    assert proto.misses == 1


@pytest.mark.asyncio
async def test_read_miss_from_peer():
    proto, send, redis = make_protocol(peers=["http://node-2:8021"])
    send.return_value = {"has_data": True, "value": "peer_val", "version": 1}
    value, state = await proto.read("k")
    assert value == "peer_val"
    assert state == MESIState.SHARED  # shared because peer had it


@pytest.mark.asyncio
async def test_handle_bus_rd_transitions_to_shared():
    proto, _, _ = make_protocol()
    proto._cache.put("k", CacheLine(key="k", value="data", state=MESIState.EXCLUSIVE))
    response = await proto.handle_bus_rd("k")
    assert response["has_data"] is True
    assert response["value"] == "data"
    line = proto._cache.get("k")
    assert line.state == MESIState.SHARED


@pytest.mark.asyncio
async def test_handle_bus_rd_modified_writes_back():
    proto, _, redis = make_protocol()
    proto._cache.put("k", CacheLine(key="k", value="dirty", state=MESIState.MODIFIED))
    response = await proto.handle_bus_rd("k")
    assert response["has_data"] is True
    # Writeback should have happened
    redis.set.assert_called()
    assert proto.writebacks == 1


@pytest.mark.asyncio
async def test_handle_bus_rdx_invalidates():
    proto, _, _ = make_protocol()
    proto._cache.put("k", CacheLine(key="k", value="v", state=MESIState.SHARED))
    await proto.handle_bus_rdx("k")
    line = proto._cache.get("k")
    assert line.state == MESIState.INVALID
    assert proto.invalidations_received == 1


def test_get_stats():
    proto, _, _ = make_protocol()
    proto.hits = 10
    proto.misses = 5
    stats = proto.get_stats()
    assert stats["hits"] == 10
    assert stats["misses"] == 5
    assert abs(stats["hit_rate"] - 0.6667) < 0.01
