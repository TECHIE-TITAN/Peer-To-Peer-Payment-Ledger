"""What a node exposes on the network: the Admin service is off unless asked for, and the port is bound to the
host named in the cluster config instead of every interface."""

from __future__ import annotations

import socket
import sys

import grpc
import pytest
import yaml

from cluster.launcher import Cluster
from ledgernet.gen import ledgernet_pb2 as pb
from ledgernet.gen import ledgernet_pb2_grpc as pb_grpc
from ledgernet.ledger.genesis import dump_genesis
from ledgernet.net.grpc_transport import GrpcTransport
from ledgernet.node import Node, parse_args
from ledgernet.node_config import load_cluster_config

SINGLE = {"consensus": "single", "storage": "memory", "ledger": "reference"}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _config(tmp_path, host="127.0.0.1"):
    genesis = tmp_path / "genesis.json"
    genesis.write_text(dump_genesis({b"\x01" * 32: 1_000}))
    doc = {
        "genesis": str(genesis),
        "nodes": [{"id": "n1", "host": host, "port": _free_port(), "data_dir": str(tmp_path / "n1")}],
    }
    path = tmp_path / "cluster.yaml"
    path.write_text(yaml.safe_dump(doc))
    return load_cluster_config(str(path))


async def _set_faults(address: str):
    async with grpc.aio.insecure_channel(address) as channel:
        await pb_grpc.AdminStub(channel).SetFaults(pb.SetFaultsRequest(rules=[]), timeout=3)


async def test_admin_service_is_not_served_by_default(tmp_path):
    config = _config(tmp_path)
    node = Node(config, "n1", configure_events=False, **SINGLE)
    await node.start()
    try:
        with pytest.raises(grpc.aio.AioRpcError) as refused:
            await _set_faults(config.node("n1").address)
        assert refused.value.code() == grpc.StatusCode.UNIMPLEMENTED
    finally:
        await node.stop()


async def test_admin_service_is_served_when_enabled(tmp_path):
    config = _config(tmp_path)
    node = Node(config, "n1", configure_events=False, enable_admin=True, **SINGLE)
    await node.start()
    try:
        await _set_faults(config.node("n1").address)  # no error
    finally:
        await node.stop()


def test_command_line_flag_defaults_to_off():
    assert parse_args(["--config", "c.yaml", "--id", "n1"]).enable_admin is False
    assert parse_args(["--config", "c.yaml", "--id", "n1", "--enable-admin"]).enable_admin is True


def test_the_launcher_turns_the_admin_service_on_because_it_injects_faults(tmp_path):
    config = _config(tmp_path)
    path = str(tmp_path / "cluster.yaml")
    assert "--enable-admin" in Cluster(path, cwd=str(tmp_path))._flags
    assert "--enable-admin" not in Cluster(path, cwd=str(tmp_path), enable_admin=False)._flags
    assert config.node("n1").host == "127.0.0.1"


def test_transport_listens_on_the_nodes_own_address_by_default():
    transport = GrpcTransport("n1", {"n1": "127.0.0.1:41234", "n2": "127.0.0.1:41235"}, 1000)
    assert transport._listen_address == "127.0.0.1:41234"


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="relies on Linux treating all of 127.0.0.0/8 as loopback"
)
@pytest.mark.parametrize("single", [True, False])
async def test_node_is_not_reachable_through_an_address_it_was_not_configured_for(tmp_path, single):
    """Bound to 127.0.0.1, the node refuses a connection to 127.0.0.2 on the same port; bound to every
    interface (the old behaviour) it would accept it."""
    config = _config(tmp_path)
    kwargs = SINGLE if single else {"consensus": "raft", "storage": "memory", "ledger": "reference"}
    node = Node(config, "n1", configure_events=False, **kwargs)
    await node.start()
    try:
        port = config.node("n1").port
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            pass  # the configured address works
        with pytest.raises(OSError), socket.create_connection(("127.0.0.2", port), timeout=2):
            pass  # another local address does not
    finally:
        await node.stop()
