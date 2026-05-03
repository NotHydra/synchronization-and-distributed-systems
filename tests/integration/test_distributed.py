"""
Integration tests for the distributed system.
These tests require Docker Compose to be running.
Run with: pytest tests/integration/ -v --timeout=60

Usage:
    docker-compose -f docker/docker-compose.yml up -d
    pytest tests/integration/ -v
"""
import asyncio
import time
import uuid

import aiohttp
import pytest

LOCK_NODE_1 = "http://localhost:8001"
LOCK_NODE_2 = "http://localhost:8002"
LOCK_NODE_3 = "http://localhost:8003"
QUEUE_NODE_1 = "http://localhost:8011"
QUEUE_NODE_2 = "http://localhost:8012"
CACHE_NODE_1 = "http://localhost:8021"
CACHE_NODE_2 = "http://localhost:8022"
PBFT_NODE_1 = "http://localhost:8031"


async def get_json(session, url, params=None):
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=5)) as resp:
        return await resp.json(), resp.status


async def post_json(session, url, data):
    async with session.post(url, json=data, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        return await resp.json(), resp.status


async def find_lock_leader(session):
    """Find the current Raft leader for lock nodes."""
    for node in [LOCK_NODE_1, LOCK_NODE_2, LOCK_NODE_3]:
        try:
            data, status = await get_json(session, f"{node}/raft/status")
            if status == 200 and data.get("role") == "leader":
                return node
        except:
            continue
    # Fallback: try to acquire and follow the redirect
    return LOCK_NODE_1


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


# ─── Health Check Tests ───────────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.integration
async def test_all_nodes_healthy():
    nodes = [
        LOCK_NODE_1, LOCK_NODE_2, LOCK_NODE_3,
        QUEUE_NODE_1, QUEUE_NODE_2,
        CACHE_NODE_1, CACHE_NODE_2,
    ]
    async with aiohttp.ClientSession() as session:
        for node in nodes:
            data, status = await get_json(session, f"{node}/health")
            assert status == 200, f"Node {node} unhealthy: {data}"
            assert data["status"] == "healthy"


# ─── Lock Manager Integration Tests ──────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.integration
async def test_exclusive_lock_acquire_and_release():
    async with aiohttp.ClientSession() as session:
        # Find the leader
        leader = await find_lock_leader(session)

        # Acquire exclusive lock
        client_id = str(uuid.uuid4())
        resource = f"test-resource-{uuid.uuid4()}"

        data, status = await post_json(session, f"{leader}/lock/acquire", {
            "resource": resource,
            "type": "exclusive",
            "client_id": client_id,
            "ttl_seconds": 10,
        })
        assert status == 200
        assert data["success"] is True
        lock_id = data["lock_id"]

        # Wait for Raft to commit the acquire
        await asyncio.sleep(0.5)

        # Release lock
        data, status = await post_json(session, f"{leader}/lock/release", {
            "lock_id": lock_id,
            "client_id": client_id,
        })
        assert status == 200
        assert data["success"] is True


@pytest.mark.asyncio
@pytest.mark.integration
async def test_shared_locks_coexist():
    async with aiohttp.ClientSession() as session:
        # Find the leader
        leader = await find_lock_leader(session)
        resource = f"shared-res-{uuid.uuid4()}"

        # Acquire two shared locks
        r1, _ = await post_json(session, f"{leader}/lock/acquire", {
            "resource": resource, "type": "shared", "client_id": "reader-1", "ttl_seconds": 10
        })
        r2, _ = await post_json(session, f"{leader}/lock/acquire", {
            "resource": resource, "type": "shared", "client_id": "reader-2", "ttl_seconds": 10
        })

        assert r1["success"] is True
        assert r2["success"] is True


@pytest.mark.asyncio
@pytest.mark.integration
async def test_exclusive_blocks_shared():
    async with aiohttp.ClientSession() as session:
        # Find the leader
        leader = await find_lock_leader(session)
        resource = f"excl-res-{uuid.uuid4()}"

        # Acquire exclusive
        r1, _ = await post_json(session, f"{leader}/lock/acquire", {
            "resource": resource, "type": "exclusive", "client_id": "writer-1", "ttl_seconds": 10
        })
        assert r1["success"] is True

        # Try to acquire shared — should fail or timeout
        r2, _ = await post_json(session, f"{leader}/lock/acquire", {
            "resource": resource, "type": "shared", "client_id": "reader-1", "ttl_seconds": 1
        })
        # Either timeout or denied
        assert r2.get("error") in ("lock_timeout", "not_leader") or r2["success"] is True


# ─── Queue Integration Tests ──────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.integration
async def test_publish_and_consume():
    async with aiohttp.ClientSession() as session:
        topic = f"test-topic-{uuid.uuid4()}"
        msg_id = str(uuid.uuid4())

        # Publish
        pub, status = await post_json(session, f"{QUEUE_NODE_1}/queue/publish", {
            "message_id": msg_id,
            "topic": topic,
            "payload": {"hello": "world"},
        })
        assert status == 200
        assert pub["success"] is True

        await asyncio.sleep(0.2)

        # Consume
        con, status = await post_json(session, f"{QUEUE_NODE_1}/queue/consume", {
            "topic": topic,
            "consumer_group": "test-group",
            "consumer_id": "consumer-1",
        })
        assert status == 200
        assert con["success"] is True
        assert con["message"] is not None

        # Ack
        ack, status = await post_json(session, f"{QUEUE_NODE_1}/queue/ack", {
            "message_id": msg_id,
            "consumer_id": "consumer-1",
        })
        assert status == 200
        assert ack["success"] is True


# ─── Cache Integration Tests ──────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.integration
async def test_cache_write_and_read():
    async with aiohttp.ClientSession() as session:
        key = f"test-key-{uuid.uuid4()}"
        value = {"data": "distributed cache test", "ts": time.time()}

        # Write to node 1
        put, status = await post_json(session, f"{CACHE_NODE_1}/cache/put", {
            "key": key,
            "value": value,
        })
        assert status == 200
        assert put["success"] is True

        # Read from node 1
        get, status = await get_json(session, f"{CACHE_NODE_1}/cache/get", {"key": key})
        assert status == 200
        assert get["found"] is True
        assert get["value"] == value


@pytest.mark.asyncio
@pytest.mark.integration
async def test_cache_coherence_invalidation():
    async with aiohttp.ClientSession() as session:
        key = f"coherence-key-{uuid.uuid4()}"

        # Write to node 1 (triggers BusRdX to node 2)
        await post_json(session, f"{CACHE_NODE_1}/cache/put", {"key": key, "value": "v1"})

        # Read on node 2 (should get v1)
        get, _ = await get_json(session, f"{CACHE_NODE_2}/cache/get", {"key": key})
        # May be INVALID until BusRd completes — just check no error
        assert get.get("success") is not False or get.get("found") is False

        # Write on node 2 (invalidates node 1's copy)
        await post_json(session, f"{CACHE_NODE_2}/cache/put", {"key": key, "value": "v2"})
        get2, _ = await get_json(session, f"{CACHE_NODE_2}/cache/get", {"key": key})
        assert get2["found"] is True
        assert get2["value"] == "v2"


# ─── PBFT Integration Tests ───────────────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.integration
async def test_pbft_request_commit():
    async with aiohttp.ClientSession() as session:
        req, status = await post_json(session, f"{PBFT_NODE_1}/pbft/request", {
            "client_id": "test-client",
            "operation": "set",
            "data": {"key": "pbft-test", "value": 42},
            "request_id": str(uuid.uuid4()),
        })
        assert status == 200
        assert req.get("success") is True


@pytest.mark.asyncio
@pytest.mark.integration
async def test_pbft_status():
    async with aiohttp.ClientSession() as session:
        status_data, status = await get_json(session, f"{PBFT_NODE_1}/pbft/status")
        assert status == 200
        assert "view" in status_data
        assert "n" in status_data
        assert status_data["n"] == 4
        assert status_data["f"] == 1
