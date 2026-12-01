"""Mutual TLS for LedgerNet: who may talk Raft, who may use the Admin service, and encryption on the wire.

A small certificate authority (CA) signs one certificate per node (its common name is the node id, e.g. ``n3``), an
``admin`` certificate and a ``client`` certificate. Every connection is mutually authenticated: a caller that does not
present a certificate signed by this CA is refused during the TLS handshake, and everything on the wire is encrypted.
Among the callers that get in:

* **a cluster node** (``n1`` ...): the only caller allowed to use the Raft service, and the id in its certificate must
  be the id the Raft message claims, so n2 cannot vote or lead as n3.
* **an operator** (``admin``): the only caller allowed to use the Admin (fault-injection) service.
* **a wallet or load generator** (``client``): uses the Ledger service. What it sends is also authenticated by the
  Ed25519 signature inside each transfer, which is what protects the money; the certificate decides who may reach
  the node at all.

gRPC's Python API cannot make client certificates optional, so every caller needs one. One port serves all three
services, and the Raft and Admin services check the caller's identity themselves (`require_identity`).

Every node certificate carries the DNS name ``ledgernet-node``. Channels connect to ``host:port`` addresses but
verify the server's certificate against that fixed name (`CHANNEL_NAME_OPTIONS`), so nothing depends on what
hostname or IP address a node happens to be reached by.

Generate a cluster's certificates with:  python -m ledgernet.net.tls generate pki n1 n2 n3 n4 n5
"""

from __future__ import annotations

import argparse
import datetime
import ipaddress
import os
import sys
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from pathlib import Path

import grpc
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

NODE_SERVER_NAME = (
    "ledgernet-node"  # DNS name in every node certificate; channels verify the server against it
)
ADMIN_IDENTITY = "admin"
CLIENT_IDENTITY = "client"
RESERVED_IDENTITIES = (ADMIN_IDENTITY, CLIENT_IDENTITY)
CA_FILE = "ca.pem"
CHANNEL_NAME_OPTIONS = [("grpc.ssl_target_name_override", NODE_SERVER_NAME)]
VALID_DAYS = 365


class TlsError(Exception):
    """The certificate files are missing or unusable. The message says which file and how to create it."""


@dataclass(frozen=True)
class Identity:
    """One certificate and its private key, as PEM bytes."""

    name: str
    cert: bytes
    key: bytes


# ---- creating a cluster's certificates


def _write(path: Path, data: bytes, mode: int) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "wb") as f:
        f.write(data)


def _name(common_name: str) -> x509.Name:
    return x509.Name(
        [
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "LedgerNet"),
            x509.NameAttribute(NameOID.COMMON_NAME, common_name),
        ]
    )


def _pem_key(key: ec.EllipticCurvePrivateKey) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def _base(subject: x509.Name, issuer: x509.Name, public_key, days: int) -> x509.CertificateBuilder:
    now = datetime.datetime.now(datetime.timezone.utc)
    return (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=days))
    )


def generate_pki(directory: str | os.PathLike, node_ids: Sequence[str], *, days: int = VALID_DAYS) -> Path:
    """Create ``ca.pem`` and, per node id plus ``admin`` and ``client``, ``<name>.pem`` and ``<name>.key`` in `directory`.

    Existing files are replaced. Private keys are written readable by their owner only. Returns the directory.
    """
    if not node_ids or len(set(node_ids)) != len(node_ids):
        raise ValueError("node_ids must be a non-empty list of distinct ids")
    reserved = [n for n in node_ids if n in RESERVED_IDENTITIES]
    if reserved:
        raise ValueError(f"{reserved[0]!r} is reserved for the operator and wallet certificates")
    out = Path(directory)
    out.mkdir(parents=True, exist_ok=True)

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = _name("LedgerNet cluster CA")
    ca_cert = (
        _base(ca_name, ca_name, ca_key.public_key(), days)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                key_cert_sign=True,
                crl_sign=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .sign(ca_key, hashes.SHA256())
    )
    _write(out / CA_FILE, ca_cert.public_bytes(serialization.Encoding.PEM), 0o644)

    for name in [*node_ids, *RESERVED_IDENTITIES]:
        key = ec.generate_private_key(ec.SECP256R1())
        builder = _base(_name(name), ca_name, key.public_key(), days).add_extension(
            x509.BasicConstraints(ca=False, path_length=None), critical=True
        )
        if name in RESERVED_IDENTITIES:
            usage = [ExtendedKeyUsageOID.CLIENT_AUTH]
        else:  # a node is a TLS server (for clients and peers) and a TLS client (towards its peers)
            usage = [ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH]
            builder = builder.add_extension(
                x509.SubjectAlternativeName(
                    [
                        x509.DNSName(NODE_SERVER_NAME),
                        x509.DNSName("localhost"),
                        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                    ]
                ),
                critical=False,
            )
        cert = builder.add_extension(x509.ExtendedKeyUsage(usage), critical=False).sign(
            ca_key, hashes.SHA256()
        )
        _write(out / f"{name}.pem", cert.public_bytes(serialization.Encoding.PEM), 0o644)
        _write(out / f"{name}.key", _pem_key(key), 0o600)
    return out


# ---- loading them


def _read(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except OSError as exc:
        raise TlsError(
            f"cannot read {path}: {exc.strerror}. Create the certificates with: "
            f"python -m ledgernet.net.tls generate {path.parent} n1 n2 n3 ..."
        ) from None


def load_ca(directory: str | os.PathLike) -> bytes:
    return _read(Path(directory) / CA_FILE)


def load_identity(directory: str | os.PathLike, name: str) -> Identity:
    base = Path(directory)
    return Identity(name, _read(base / f"{name}.pem"), _read(base / f"{name}.key"))


@dataclass(frozen=True)
class TlsSetup:
    """The CA plus one identity: everything a node, wallet or operator tool needs to talk to the cluster."""

    ca: bytes
    identity: Identity

    def server_credentials(self) -> grpc.ServerCredentials:
        return server_credentials(self.ca, self.identity)

    def channel_credentials(self) -> grpc.ChannelCredentials:
        return channel_credentials(self.ca, self.identity)

    def secure_channel(self, address: str, options: Sequence[tuple[str, object]] = ()) -> grpc.aio.Channel:
        """A channel to a node at "host:port" that verifies the node against the CA and presents our identity."""
        return grpc.aio.secure_channel(
            address, self.channel_credentials(), options=[*options, *CHANNEL_NAME_OPTIONS]
        )


def load_tls(directory: str | os.PathLike, name: str) -> TlsSetup:
    """The CA and the certificate named `name` (a node id, ``admin`` or ``client``) from a pki directory."""
    return TlsSetup(load_ca(directory), load_identity(directory, name))


# ---- gRPC credentials


def server_credentials(ca: bytes, identity: Identity) -> grpc.ServerCredentials:
    """Serve with `identity` and refuse every caller that does not present a certificate signed by `ca`."""
    return grpc.ssl_server_credentials(
        [(identity.key, identity.cert)], root_certificates=ca, require_client_auth=True
    )


def channel_credentials(ca: bytes, identity: Identity) -> grpc.ChannelCredentials:
    """Verify the server against `ca` and present `identity` (a node, admin or client certificate)."""
    return grpc.ssl_channel_credentials(
        root_certificates=ca, private_key=identity.key, certificate_chain=identity.cert
    )


# ---- who is calling (server side)


def peer_identity(context) -> str | None:
    """The common name of the certificate the caller presented, or None (the connection is not TLS)."""
    auth = context.auth_context() or {}
    if b"ssl" not in auth.get("transport_security_type", []):
        return None
    names = auth.get("x509_common_name", [])
    return names[0].decode() if names else None


async def require_identity(context, allowed: Collection[str], claimed: str | None = None) -> None:
    """Abort the call with PERMISSION_DENIED unless the caller's certificate names someone in `allowed` and, when
    `claimed` is given, names exactly that id (a message that says "I am n3" must come from n3's certificate).
    """
    who = peer_identity(context)
    if who is None:
        await context.abort(
            grpc.StatusCode.PERMISSION_DENIED, "a certificate from the cluster CA is required"
        )
    if who not in allowed:
        await context.abort(grpc.StatusCode.PERMISSION_DENIED, f"{who!r} may not call this service")
    if claimed is not None and who != claimed:
        await context.abort(
            grpc.StatusCode.PERMISSION_DENIED, f"certificate of {who!r} used to speak as {claimed!r}"
        )


# ---- command line


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="python -m ledgernet.net.tls",
        description="Create a LedgerNet certificate authority and certificates.",
    )
    sub = p.add_subparsers(dest="command", required=True)
    gen = sub.add_parser(
        "generate", help="create ca.pem plus a certificate and key per node, for the operator and for wallets"
    )
    gen.add_argument("directory", help="where to write the files, e.g. pki")
    gen.add_argument("node_ids", nargs="+", help="node ids, e.g. n1 n2 n3 n4 n5")
    gen.add_argument("--days", type=int, default=VALID_DAYS, help="validity in days (default %(default)s)")
    args = p.parse_args(argv)
    try:
        out = generate_pki(args.directory, args.node_ids, days=args.days)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    names = ", ".join([*args.node_ids, *RESERVED_IDENTITIES])
    print(f"wrote {out}/{CA_FILE} and certificates for: {names}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
