"""With TLS on, who may call what: Raft only from the node a message claims to come from, Admin only from the
operator, the Ledger service from any member, and nobody without a certificate from the cluster CA."""

from __future__ import annotations

import socket

import grpc
import pytest
import yaml

from ledgernet.common.interfaces import RaftRpcHandler
from ledgernet.common.rpc_types import (
    AppendEntriesResponse,
    InstallSnapshotResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)
from ledgernet.gen import ledgernet_pb2 as pb
from ledgernet.gen import ledgernet_pb2_grpc as pb_grpc
from ledgernet.ledger.genesis import dump_genesis
from ledgernet.net import tls
from ledgernet.net.grpc_transport import GrpcTransport
from ledgernet.node import Node, main
from ledgernet.node_config import load_cluster_config

NODES = ["n1", "n2", "n3"]
DENIED = grpc.StatusCode.PERMISSION_DENIED


def _free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    try:
        for s in socks:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    return tls.generate_pki(tmp_path_factory.mktemp("pki"), NODES)


@pytest.fixture(scope="module")
def other_pki(tmp_path_factory):
    return tls.generate_pki(tmp_path_factory.mktemp("other"), NODES)


# ---- the Raft service


class Recorder(RaftRpcHandler):
    """Stands in for a RaftNode: records every message that gets past the authorization check."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def on_request_vote(self, req):
        self.calls.append("RequestVote")
        return RequestVoteResponse(req.term, False)

    async def on_append_entries(self, req):
        self.calls.append("AppendEntries")
        return AppendEntriesResponse(req.term, True)

    async def on_install_snapshot(self, req):
        self.calls.append("InstallSnapshot")
        return InstallSnapshotResponse(req.term)


@pytest.fixture
async def raft(pki):
    """Three TLS transports (n1, n2, n3) on localhost; yields them with their recorders and addresses."""
    ports = _free_ports(3)
    addresses = {n: f"127.0.0.1:{p}" for n, p in zip(NODES, ports)}
    recorders = {n: Recorder() for n in NODES}
    transports = {n: GrpcTransport(n, addresses, 1000, tls=tls.load_tls(pki, n)) for n in NODES}
    for n in NODES:
        await transports[n].start(recorders[n])
    yield transports, recorders, addresses
    for t in transports.values():
        await t.stop()


def _message(method: str, claimed: str):
    """A Raft message of the given kind that says it comes from `claimed`."""
    if method == "RequestVote":
        return pb.RequestVoteRequest(term=9, candidate_id=claimed)
    if method == "AppendEntries":
        return pb.AppendEntriesRequest(term=9, leader_id=claimed)
    return pb.InstallSnapshotRequest(term=9, leader_id=claimed, last_included_index=1, last_included_term=1)


async def _call(channel, method: str, claimed: str):
    async with channel:
        return await getattr(pb_grpc.RaftStub(channel), method)(_message(method, claimed), timeout=3)


METHODS = ["RequestVote", "AppendEntries", "InstallSnapshot"]


async def test_nodes_talk_to_each_other_over_mutual_tls(raft):
    transports, recorders, _ = raft
    reply = await transports["n2"].request_vote("n1", RequestVoteRequest(3, "n2", 0, 0))
    assert reply == RequestVoteResponse(3, False)
    assert recorders["n1"].calls == ["RequestVote"]


@pytest.mark.parametrize("method", METHODS)
async def test_a_node_may_send_raft_messages_as_itself(raft, pki, method):
    _, recorders, addresses = raft
    await _call(tls.load_tls(pki, "n2").secure_channel(addresses["n1"]), method, claimed="n2")
    assert recorders["n1"].calls == [method]


@pytest.mark.parametrize("method", METHODS)
async def test_a_node_cannot_send_raft_messages_as_another_node(raft, pki, method):
    _, recorders, addresses = raft
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _call(tls.load_tls(pki, "n2").secure_channel(addresses["n1"]), method, claimed="n3")
    assert refused.value.code() == DENIED
    assert recorders["n1"].calls == []  # the message never reached Raft


@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("who", ["client", "admin"])
async def test_wallet_and_operator_certificates_may_not_speak_raft(raft, pki, method, who):
    _, recorders, addresses = raft
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _call(tls.load_tls(pki, who).secure_channel(addresses["n1"]), method, claimed="n2")
    assert refused.value.code() == DENIED
    assert recorders["n1"].calls == []


@pytest.mark.parametrize("method", METHODS)
async def test_a_stranger_with_a_certificate_from_another_ca_never_gets_past_the_handshake(
    raft, pki, other_pki, method
):
    _, recorders, addresses = raft
    stranger = tls.TlsSetup(tls.load_ca(pki), tls.load_identity(other_pki, "n2"))
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _call(stranger.secure_channel(addresses["n1"]), method, claimed="n2")
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE
    assert recorders["n1"].calls == []


@pytest.mark.parametrize("method", METHODS)
async def test_a_plaintext_connection_cannot_reach_raft(raft, method):
    _, recorders, addresses = raft
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _call(grpc.aio.insecure_channel(addresses["n1"]), method, claimed="n2")
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE
    assert recorders["n1"].calls == []


# ---- the Admin and Ledger services of a real node


@pytest.fixture
async def node(tmp_path):
    pki_dir = tls.generate_pki(tmp_path / "pki", ["n1"])
    genesis = tmp_path / "genesis.json"
    genesis.write_text(dump_genesis({b"\x01" * 32: 1_000}))
    [port] = _free_ports(1)
    doc = {
        "genesis": str(genesis),
        "tls": {"dir": str(pki_dir)},
        "nodes": [{"id": "n1", "host": "127.0.0.1", "port": port, "data_dir": str(tmp_path / "n1")}],
    }
    (tmp_path / "cluster.yaml").write_text(yaml.safe_dump(doc))
    config = load_cluster_config(str(tmp_path / "cluster.yaml"))
    started = Node(
        config,
        "n1",
        consensus="single",
        storage="memory",
        ledger="reference",
        enable_admin=True,
        configure_events=False,
    )
    await started.start()
    yield pki_dir, config.node("n1").address
    await started.stop()


async def _set_faults(address, setup):
    async with setup.secure_channel(address) as channel:
        await pb_grpc.AdminStub(channel).SetFaults(pb.SetFaultsRequest(rules=[]), timeout=3)


async def test_only_the_operator_may_use_the_admin_service(node):
    pki_dir, address = node
    await _set_faults(address, tls.load_tls(pki_dir, "admin"))  # allowed
    for who in ("n1", "client"):  # the node's own certificate and a wallet's are not enough
        with pytest.raises(grpc.aio.AioRpcError) as refused:
            await _set_faults(address, tls.load_tls(pki_dir, who))
        assert refused.value.code() == DENIED


async def test_a_wallet_can_use_the_ledger_service_and_a_plaintext_client_cannot(node):
    pki_dir, address = node
    async with tls.load_tls(pki_dir, "client").secure_channel(address) as channel:
        status = await pb_grpc.LedgerStub(channel).GetStatus(pb.GetStatusRequest(), timeout=3)
    assert status.node_id == "n1" and status.total_balance == 1_000
    async with grpc.aio.insecure_channel(address) as channel:
        with pytest.raises(grpc.aio.AioRpcError) as refused:
            await pb_grpc.LedgerStub(channel).GetStatus(pb.GetStatusRequest(), timeout=3)
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE


def test_a_node_without_its_certificates_refuses_to_start_and_says_how_to_create_them(tmp_path, capsys):
    genesis = tmp_path / "genesis.json"
    genesis.write_text(dump_genesis({b"\x01" * 32: 1_000}))
    doc = {
        "genesis": str(genesis),
        "tls": {"dir": str(tmp_path / "missing_pki")},
        "nodes": [{"id": "n1", "host": "127.0.0.1", "port": 50999, "data_dir": str(tmp_path / "n1")}],
    }
    (tmp_path / "cluster.yaml").write_text(yaml.safe_dump(doc))
    assert main(["--config", str(tmp_path / "cluster.yaml"), "--id", "n1"]) == 2
    assert "python -m ledgernet.net.tls generate" in capsys.readouterr().err
