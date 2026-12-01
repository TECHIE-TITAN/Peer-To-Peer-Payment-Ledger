"""Security of a real cluster of node processes: it runs over mutual TLS, outsiders cannot talk to it, and the
attack that works on a plaintext cluster (a forged Raft message with a huge term) does nothing to a TLS one.
"""

from __future__ import annotations

import asyncio

import grpc
import pytest
from e2e_support import RS, finish
from e2e_support import Wallet as _Wallet

from ledgernet.client import COMMITTED
from ledgernet.common.types import TxStatus
from ledgernet.gen import ledgernet_pb2 as pb
from ledgernet.gen import ledgernet_pb2_grpc as pb_grpc
from ledgernet.net import tls

HUGE_TERM = 10**9
NODES3 = ["n1", "n2", "n3"]


@pytest.fixture
def people():
    return {name: _Wallet.new() for name in ("alice", "bob")}


async def _start(make_cluster, people, **kwargs):
    cluster = await make_cluster({people["alice"]: 500 * RS, people["bob"]: 0}, n=3, **kwargs)
    await cluster.wait_for_leader()
    return cluster


async def _vote_as_node(channel, claimed: str):
    """The attack: a RequestVote that claims to be `claimed` and carries an enormous election term. A node that
    believed it would step down and adopt that term, so no leader could ever be elected again."""
    async with channel:
        return await pb_grpc.RaftStub(channel).RequestVote(
            pb.RequestVoteRequest(term=HUGE_TERM, candidate_id=claimed, last_log_index=0, last_log_term=0),
            timeout=5,
        )


async def _terms(cluster) -> dict[str, int]:
    return {n: s.term for n, s in (await cluster.statuses()).items()}


async def test_a_tls_cluster_runs_with_mutual_tls_and_still_serves_wallets_and_passes_the_audit(
    make_cluster, people
):
    cluster = await _start(make_cluster, people)
    assert cluster.config.tls_dir is not None
    for node_id in cluster.node_ids:
        assert "tls=mutual" in cluster.tail(node_id, lines=50)  # every node says so in its own log
    result = await cluster.client.submit(people["alice"].transfer(people["bob"], 100 * RS, 1))
    assert result.outcome == COMMITTED and result.tx_status == TxStatus.APPLIED
    await finish(cluster, 500 * RS)


async def test_a_plaintext_client_cannot_use_any_node(make_cluster, people):
    cluster = await _start(make_cluster, people)
    for node_id in cluster.node_ids:
        async with grpc.aio.insecure_channel(cluster.address(node_id)) as channel:
            with pytest.raises(grpc.aio.AioRpcError) as refused:
                await pb_grpc.LedgerStub(channel).GetStatus(pb.GetStatusRequest(), timeout=3)
        assert refused.value.code() == grpc.StatusCode.UNAVAILABLE


async def test_an_outsider_cannot_disrupt_a_tls_cluster_with_forged_raft_messages(
    make_cluster, people, tmp_path
):
    cluster = await _start(make_cluster, people)
    leader = await cluster.wait_for_leader()
    terms_before = await _terms(cluster)
    ca = tls.load_ca(cluster.config.tls_dir)  # a public file: the attacker may well have it
    address = cluster.address(leader)

    # 1. A stranger with a certificate from his own CA, pretending to be n2: refused at the handshake.
    stranger_dir = tls.generate_pki(tmp_path / "stranger", NODES3)
    stranger = tls.TlsSetup(ca, tls.load_identity(stranger_dir, "n2"))
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _vote_as_node(stranger.secure_channel(address), "n2")
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE

    # 2. A genuine wallet certificate (a stolen or misused wallet) pretending to be a node: not allowed to speak Raft.
    with pytest.raises(grpc.aio.AioRpcError) as denied:
        await _vote_as_node(cluster.channel(leader), "n2")
    assert denied.value.code() == grpc.StatusCode.PERMISSION_DENIED

    # 3. No certificate at all.
    with pytest.raises(grpc.aio.AioRpcError) as plain:
        await _vote_as_node(grpc.aio.insecure_channel(address), "n2")
    assert plain.value.code() == grpc.StatusCode.UNAVAILABLE

    await asyncio.sleep(1.5)  # more than an election timeout: any disruption would show by now
    assert await _terms(cluster) == terms_before  # nobody adopted the forged term
    assert await cluster.leader() == leader  # and the leader is still the leader
    result = await cluster.client.submit(people["alice"].transfer(people["bob"], 50 * RS, 1))
    assert result.outcome == COMMITTED and result.tx_status == TxStatus.APPLIED  # the cluster still commits
    await finish(cluster, 500 * RS)


async def test_control_the_same_forged_message_does_disrupt_a_cluster_without_tls(make_cluster, people):
    """Why the defence matters: with TLS off, anyone who can reach the port can force the leader to step down."""
    cluster = await _start(make_cluster, people, tls=False)
    leader = await cluster.wait_for_leader()
    address = cluster.address(leader)
    await _vote_as_node(grpc.aio.insecure_channel(address), "n2")  # accepted: nothing checks who is calling
    assert (await cluster.statuses())[leader].term >= HUGE_TERM  # the leader adopted the forged term
    result = await cluster.client.submit(people["alice"].transfer(people["bob"], 1 * RS, 1))
    assert (
        result.outcome == COMMITTED
    )  # the cluster recovers by electing again, but it was knocked over by one packet


async def test_only_the_operator_can_inject_faults_into_a_real_cluster(make_cluster, people, tmp_path):
    cluster = await _start(make_cluster, people)
    target = cluster.node_ids[0]
    ca = tls.load_ca(cluster.config.tls_dir)

    async def set_faults(setup):
        async with setup.secure_channel(cluster.address(target)) as channel:
            await pb_grpc.AdminStub(channel).SetFaults(pb.SetFaultsRequest(rules=[]), timeout=3)

    for name in ("client", target):  # a wallet's certificate and a node's own certificate are not enough
        with pytest.raises(grpc.aio.AioRpcError) as denied:
            await set_faults(tls.load_tls(cluster.config.tls_dir, name))
        assert denied.value.code() == grpc.StatusCode.PERMISSION_DENIED
    stranger = tls.TlsSetup(ca, tls.load_identity(tls.generate_pki(tmp_path / "s", NODES3), "n1"))
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await set_faults(stranger)
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE
    await set_faults(tls.load_tls(cluster.config.tls_dir, "admin"))  # the operator can
    await cluster.heal()  # and so can the launcher, which holds the admin certificate
