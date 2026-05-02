import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from src.consensus.raft import RaftNode, RaftRole, LogEntry
from src.utils.config import NodeConfig


def make_config(node_id: str) -> NodeConfig:
    cfg = NodeConfig()
    cfg.node_id = node_id
    cfg.raft_election_timeout_min = 50
    cfg.raft_election_timeout_max = 100
    cfg.raft_heartbeat_interval = 20
    return cfg


def make_redis_mock():
    mock = AsyncMock()
    mock.get.return_value = None
    mock.set.return_value = True
    return mock


def make_send_mock(response=None):
    async def send(peer, msg_type, payload):
        return response
    return send


@pytest.mark.asyncio
async def test_initial_state():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, ["http://node-2:8001", "http://node-3:8001"], make_send_mock(), redis)
    await node._load_persistent_state()

    assert node.role == RaftRole.FOLLOWER
    assert node.current_term == 0
    assert node.voted_for is None
    assert len(node.log) == 0


@pytest.mark.asyncio
async def test_request_vote_granted():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    await node._load_persistent_state()

    response = await node.handle_request_vote("node-2", {
        "term": 1,
        "candidate_id": "node-2",
        "last_log_index": -1,
        "last_log_term": 0,
    })

    assert response["vote_granted"] is True
    assert node.voted_for == "node-2"
    assert node.current_term == 1


@pytest.mark.asyncio
async def test_request_vote_denied_lower_term():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    node.current_term = 5

    response = await node.handle_request_vote("node-2", {
        "term": 3,
        "candidate_id": "node-2",
        "last_log_index": -1,
        "last_log_term": 0,
    })

    assert response["vote_granted"] is False


@pytest.mark.asyncio
async def test_request_vote_denied_already_voted():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    node.current_term = 1
    node.voted_for = "node-3"

    response = await node.handle_request_vote("node-2", {
        "term": 1,
        "candidate_id": "node-2",
        "last_log_index": -1,
        "last_log_term": 0,
    })

    assert response["vote_granted"] is False


@pytest.mark.asyncio
async def test_append_entries_heartbeat():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    await node._load_persistent_state()

    response = await node.handle_append_entries("leader", {
        "term": 1,
        "leader_id": "leader",
        "prev_log_index": -1,
        "prev_log_term": 0,
        "entries": [],
        "leader_commit": -1,
    })

    assert response["success"] is True
    assert node.leader_id == "leader"
    assert node.current_term == 1


@pytest.mark.asyncio
async def test_append_entries_rejects_old_term():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    node.current_term = 5

    response = await node.handle_append_entries("old-leader", {
        "term": 3,
        "leader_id": "old-leader",
        "prev_log_index": -1,
        "prev_log_term": 0,
        "entries": [],
        "leader_commit": -1,
    })

    assert response["success"] is False


@pytest.mark.asyncio
async def test_log_replication():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    await node._load_persistent_state()
    node.current_term = 1

    entry = {"term": 1, "index": 0, "command": "test_cmd", "data": {"key": "value"}}
    response = await node.handle_append_entries("leader", {
        "term": 1,
        "leader_id": "leader",
        "prev_log_index": -1,
        "prev_log_term": 0,
        "entries": [entry],
        "leader_commit": 0,
    })

    assert response["success"] is True
    assert len(node.log) == 1
    assert node.log[0].command == "test_cmd"
    assert node.commit_index == 0


@pytest.mark.asyncio
async def test_become_leader_sets_state():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, ["http://node-2:8001"], make_send_mock(), redis)
    node.current_term = 1

    await node._become_leader()

    assert node.role == RaftRole.LEADER
    assert node.leader_id == "node-1"


@pytest.mark.asyncio
async def test_submit_fails_when_not_leader():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    node.role = RaftRole.FOLLOWER

    result = await node.submit("cmd", {"data": 1})
    assert result["success"] is False
    assert result["error"] == "not_leader"


def test_is_log_up_to_date_empty_log():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, [], make_send_mock(), redis)
    assert node._is_log_up_to_date(-1, 0) is True


def test_raft_status():
    cfg = make_config("node-1")
    redis = make_redis_mock()
    node = RaftNode(cfg, ["http://node-2:8001"], make_send_mock(), redis)
    status = node.get_status()

    assert status["node_id"] == "node-1"
    assert status["role"] == "follower"
    assert "term" in status
