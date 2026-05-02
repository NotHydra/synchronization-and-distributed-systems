import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from src.consensus.pbft import (
    PBFTNode, PBFTPhase, PBFTLog, RequestContext, compute_digest
)
from src.utils.config import NodeConfig


def make_config(node_id: str, port: int = 8031) -> NodeConfig:
    cfg = NodeConfig()
    cfg.node_id = node_id
    cfg.host = "localhost"
    cfg.port = port
    cfg.pbft_peers = [
        "http://localhost:8032",
        "http://localhost:8033",
        "http://localhost:8034",
    ]
    return cfg


# ─── Utility Tests ────────────────────────────────────────────────────────────

def test_compute_digest_deterministic():
    data = {"operation": "set", "data": {"key": "k", "value": "v"}, "request_id": "req-1"}
    d1 = compute_digest(data)
    d2 = compute_digest(data)
    assert d1 == d2
    assert len(d1) == 64  # SHA256 hex


def test_compute_digest_different_for_different_data():
    d1 = compute_digest({"a": 1})
    d2 = compute_digest({"a": 2})
    assert d1 != d2


# ─── PBFTNode Tests ───────────────────────────────────────────────────────────

def make_pbft_node(node_id="pbft-1", port=8031, byzantine=False):
    cfg = make_config(node_id, port)
    node = PBFTNode(cfg, byzantine=byzantine)
    node._session = AsyncMock()
    # Mock send_message to avoid actual HTTP calls
    node.send_message = AsyncMock(return_value={"status": "ok"})
    return node


def test_is_primary_view_0():
    node = make_pbft_node("pbft-1", 8031)
    # View 0, all_nodes sorted: pbft-1 is at index 0 if it's first alphabetically
    # Actually depends on list order: [self_url] + peers
    # self_url = http://localhost:8031
    # peers = [...8032, ...8033, ...8034]
    # primary = all_nodes[0 % 4] = http://localhost:8031 → pbft-1
    assert node.is_primary() is True


def test_primary_url_view_0():
    node = make_pbft_node("pbft-1", 8031)
    assert node.primary_url() == "http://localhost:8031"


def test_is_not_primary_view_1():
    node = make_pbft_node("pbft-1", 8031)
    node.current_view = 1
    # Primary is now all_nodes[1 % 4] = http://localhost:8032, not pbft-1
    assert node.is_primary() is False


@pytest.mark.asyncio
async def test_handle_pre_prepare_valid():
    node = make_pbft_node("pbft-2", 8032)
    node.current_view = 0

    request_data = {"request_id": "r1", "client_id": "c1", "operation": "set", "data": {"k": "v"}}
    digest = compute_digest({
        "operation": request_data["operation"],
        "data": request_data["data"],
        "request_id": request_data["request_id"],
    })

    await node._handle_pre_prepare("pbft-1", {
        "view": 0,
        "seq_num": 1,
        "digest": digest,
        "request": request_data,
    })

    # Should have sent PREPARE to peers
    assert node.send_message.called
    assert 1 in node._log


@pytest.mark.asyncio
async def test_handle_pre_prepare_wrong_view():
    node = make_pbft_node("pbft-2", 8032)
    node.current_view = 1  # expecting view 1

    request_data = {"request_id": "r1", "client_id": "c1", "operation": "noop", "data": None}
    digest = compute_digest({"operation": "noop", "data": None, "request_id": "r1"})

    await node._handle_pre_prepare("pbft-1", {
        "view": 0,  # wrong view
        "seq_num": 1,
        "digest": digest,
        "request": request_data,
    })

    assert 1 not in node._log


@pytest.mark.asyncio
async def test_handle_pre_prepare_digest_mismatch_byzantine():
    node = make_pbft_node("pbft-2", 8032)
    node.current_view = 0

    request_data = {"request_id": "r1", "client_id": "c1", "operation": "set", "data": {"k": "v"}}
    # Send wrong digest (simulating Byzantine primary)
    wrong_digest = "deadbeef" * 8

    await node._handle_pre_prepare("byzantine-primary", {
        "view": 0,
        "seq_num": 1,
        "digest": wrong_digest,
        "request": request_data,
    })

    # Should NOT create log entry due to digest mismatch
    assert 1 not in node._log


@pytest.mark.asyncio
async def test_handle_prepare_advances_phase():
    node = make_pbft_node("pbft-1", 8031)
    node.current_view = 0
    node._n = 4
    node._f = 1
    node._quorum = 3

    digest = compute_digest({"op": "test"})
    node._log[1] = PBFTLog(seq_num=1, view=0, digest=digest, phase=PBFTPhase.PRE_PREPARE)

    # Send 2f=2 prepare messages (quorum-1)
    for sender in ["pbft-2", "pbft-3"]:
        await node._handle_prepare(sender, {
            "view": 0, "seq_num": 1, "digest": digest, "node_id": sender
        })

    assert node._log[1].phase == PBFTPhase.PREPARE


@pytest.mark.asyncio
async def test_handle_commit_marks_committed():
    node = make_pbft_node("pbft-1", 8031)
    node.current_view = 0
    node._n = 4
    node._f = 1
    node._quorum = 3

    digest = compute_digest({"op": "test"})
    ctx = RequestContext(request_id="r1", client_id="c1", operation="test", data=None)
    node._log[1] = PBFTLog(seq_num=1, view=0, digest=digest, request=ctx, phase=PBFTPhase.PREPARE)

    # Send 2f+1=3 commits
    for sender in ["pbft-1", "pbft-2", "pbft-3"]:
        await node._handle_commit(sender, {
            "view": 0, "seq_num": 1, "digest": digest, "node_id": sender
        })

    assert node._log[1].committed is True


def test_pbft_status():
    node = make_pbft_node("pbft-1", 8031)
    # access via method (no HTTP)
    status = {
        "node_id": node.node_id,
        "view": node.current_view,
        "is_primary": node.is_primary(),
        "n": node._n,
        "f": node._f,
    }
    assert status["node_id"] == "pbft-1"
    assert status["n"] == 4
    assert status["f"] == 1
