"""GrpcTransport (V7.3): Raft's network, over gRPC.

Client side: one lazily created, reused `grpc.aio` channel per peer. Every call goes through the fault
injector and has a deadline; any gRPC or timeout failure becomes `TransportError`, which is the only error
Raft knows how to handle.

With TLS (`tls=`) every channel and the server use mutual TLS and the Raft service accepts a message only from the
certificate of the node it claims to come from (see ledgernet.net.tls); without it the transport is plaintext, as
before, and logs a warning.

Server side: `start(handler)` builds the node's single gRPC server. The Raft service is added here because it
needs the handler (the RaftNode). The Ledger and Admin services share the same port: node.py passes
`extra_services`, a function that registers them on the server before it starts (a grpc.aio server cannot
gain services once running).

`RaftNode` owns `start()`/`stop()` of the transport. Nobody else may call them.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Collection
from typing import Any

import grpc

from ledgernet.common.errors import TransportError
from ledgernet.common.interfaces import RaftRpcHandler, Transport
from ledgernet.common.rpc_types import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    InstallSnapshotRequest,
    InstallSnapshotResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)
from ledgernet.common.types import NodeId
from ledgernet.gen import ledgernet_pb2 as pb
from ledgernet.gen import ledgernet_pb2_grpc as pb_grpc
from ledgernet.net.convert import from_proto, to_proto
from ledgernet.net.faults import FaultInjector
from ledgernet.net.tls import TlsSetup, require_identity

logger = logging.getLogger(__name__)

MAX_MESSAGE_BYTES = 64 * 1024 * 1024  # snapshots travel in one message
GRPC_OPTIONS = [
    ("grpc.max_send_message_length", MAX_MESSAGE_BYTES),
    ("grpc.max_receive_message_length", MAX_MESSAGE_BYTES),
]
# Peer channels also cap gRPC's reconnect backoff (default: 1 s growing x1.6 up to 120 s). A peer that was down for a
# while (a restart replaying a long log) would otherwise go unreached for seconds after it is listening again.
CHANNEL_OPTIONS = [
    *GRPC_OPTIONS,
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.min_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 1000),
]


class GrpcTransport(Transport):
    def __init__(
        self,
        node_id: NodeId,
        peer_addresses: dict[NodeId, str],
        rpc_timeout_ms: int,
        injector: FaultInjector | None = None,
        *,
        listen_address: str | None = None,
        extra_services: Callable[[grpc.aio.Server], None] | None = None,
        tls: TlsSetup | None = None,
    ) -> None:
        """`peer_addresses` maps node id -> "host:port" (it may include this node itself).

        `listen_address` defaults to this node's own "host:port" from `peer_addresses` (not to every interface).
        `extra_services` registers the Ledger/Admin services on the server before it starts.
        """
        self._node_id = node_id
        self._peers = {n: a for n, a in peer_addresses.items() if n != node_id}
        self._rpc_timeout_s = rpc_timeout_ms / 1000.0
        self._injector = injector
        if listen_address is None:
            own = peer_addresses.get(node_id)
            if own is None:
                raise ValueError(f"no listen_address given and {node_id} is not in peer_addresses")
            listen_address = own
        self._listen_address = listen_address
        self._extra_services = extra_services
        self._tls = tls
        self._server: grpc.aio.Server | None = None
        self._channels: dict[NodeId, grpc.aio.Channel] = {}
        self._stubs: dict[NodeId, pb_grpc.RaftStub] = {}
        self.port: int | None = None  # the port actually bound (useful when listening on port 0)

    # ---- lifecycle (called by RaftNode only)

    async def start(self, handler: RaftRpcHandler) -> None:
        if self._server is not None:
            raise RuntimeError("transport already started")
        server = grpc.aio.server(options=GRPC_OPTIONS)
        allowed = (
            set(self._peers) if self._tls is not None else None
        )  # only the other nodes may speak Raft to us
        pb_grpc.add_RaftServicer_to_server(_RaftServicer(handler, allowed), server)
        if self._extra_services is not None:
            self._extra_services(server)
        if self._tls is not None:
            self.port = server.add_secure_port(self._listen_address, self._tls.server_credentials())
        else:
            logger.warning(
                "%s: TLS is OFF, so Raft traffic is unencrypted and unauthenticated", self._node_id
            )
            self.port = server.add_insecure_port(self._listen_address)
        if self.port == 0:
            raise TransportError(f"cannot listen on {self._listen_address}")
        await server.start()
        self._server = server
        logger.info("%s listening on %s", self._node_id, self._listen_address)

    async def stop(self) -> None:
        server, self._server = self._server, None
        channels, self._channels, self._stubs = list(self._channels.values()), {}, {}
        for channel in channels:
            await channel.close()
        if server is not None:
            await server.stop(0)

    # ---- client side

    def _stub(self, target: NodeId) -> pb_grpc.RaftStub:
        stub = self._stubs.get(target)
        if stub is None:
            address = self._peers.get(target)
            if address is None:
                raise TransportError(f"unknown peer {target}")
            if self._tls is not None:
                channel = self._tls.secure_channel(address, CHANNEL_OPTIONS)
            else:
                channel = grpc.aio.insecure_channel(address, options=CHANNEL_OPTIONS)
            self._channels[target] = channel
            stub = self._stubs[target] = pb_grpc.RaftStub(channel)
        return stub

    async def _invoke(self, target: NodeId, method: str, request) -> Any:
        stub = self._stub(target)  # raises TransportError for an unknown peer

        async def send():
            try:
                message = await getattr(stub, method)(to_proto(request), timeout=self._rpc_timeout_s)
            except grpc.aio.AioRpcError as exc:
                raise TransportError(f"{method} to {target}: {exc.code().name}") from exc
            except asyncio.TimeoutError as exc:
                raise TransportError(f"{method} to {target}: timeout") from exc
            return from_proto(message)

        if self._injector is None:
            return await send()
        return await self._injector.around(target, send)

    async def request_vote(self, target: NodeId, req: RequestVoteRequest) -> RequestVoteResponse:
        return await self._invoke(target, "RequestVote", req)

    async def append_entries(self, target: NodeId, req: AppendEntriesRequest) -> AppendEntriesResponse:
        return await self._invoke(target, "AppendEntries", req)

    async def install_snapshot(self, target: NodeId, req: InstallSnapshotRequest) -> InstallSnapshotResponse:
        return await self._invoke(target, "InstallSnapshot", req)


class _RaftServicer(pb_grpc.RaftServicer):
    """Server side: proto -> dataclass -> RaftNode handler -> dataclass -> proto.

    `allowed_peers` is the set of node ids that may call (None means anyone, the plaintext case). A caller must
    present the certificate of the node id written in its message, so n2 cannot vote or lead as n3."""

    def __init__(self, handler: RaftRpcHandler, allowed_peers: Collection[str] | None = None) -> None:
        self._handler = handler
        self._allowed_peers = allowed_peers

    async def _authorize(self, context, claimed_id: str) -> None:
        if self._allowed_peers is not None:
            await require_identity(context, self._allowed_peers, claimed=claimed_id)

    async def RequestVote(self, request: pb.RequestVoteRequest, context) -> pb.RequestVoteResponse:
        await self._authorize(context, request.candidate_id)
        return to_proto(await self._handler.on_request_vote(from_proto(request)))

    async def AppendEntries(self, request: pb.AppendEntriesRequest, context) -> pb.AppendEntriesResponse:
        await self._authorize(context, request.leader_id)
        return to_proto(await self._handler.on_append_entries(from_proto(request)))

    async def InstallSnapshot(
        self, request: pb.InstallSnapshotRequest, context
    ) -> pb.InstallSnapshotResponse:
        await self._authorize(context, request.leader_id)
        return to_proto(await self._handler.on_install_snapshot(from_proto(request)))


__all__ = ["MAX_MESSAGE_BYTES", "GrpcTransport"]
