"""Mutual TLS: the certificates, who the handshake lets in, and the cluster config section that turns it on."""

from __future__ import annotations

import stat

import grpc
import pytest
from cryptography import x509
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from ledgernet.net import tls
from ledgernet.node_config import parse_cluster_config

NODES = ["n1", "n2", "n3"]


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    return tls.generate_pki(tmp_path_factory.mktemp("pki"), NODES)


@pytest.fixture(scope="module")
def other_pki(tmp_path_factory):
    """A second, unrelated cluster with the same node ids: its certificates must be worthless to the first."""
    return tls.generate_pki(tmp_path_factory.mktemp("other_pki"), NODES)


def _cert(directory, name) -> x509.Certificate:
    return x509.load_pem_x509_certificate((directory / f"{name}.pem").read_bytes())


# ---- creating certificates


def test_generate_creates_a_ca_and_a_certificate_per_node_plus_admin_and_client(pki):
    expected = {"ca.pem"} | {f"{n}.{ext}" for n in [*NODES, "admin", "client"] for ext in ("pem", "key")}
    assert {p.name for p in pki.iterdir()} == expected


def test_private_keys_are_readable_only_by_their_owner(pki):
    for key in pki.glob("*.key"):
        assert stat.S_IMODE(key.stat().st_mode) == 0o600, key.name


def test_every_certificate_chains_to_the_ca_and_carries_the_right_name(pki):
    ca = _cert(pki, "ca")
    for name in [*NODES, "admin", "client"]:
        cert = _cert(pki, name)
        cert.verify_directly_issued_by(ca)  # raises if it was not signed by this CA
        assert cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value == name


def test_node_certificates_are_servers_and_clients_but_admin_and_client_are_clients_only(pki):
    def usages(name):
        return set(_cert(pki, name).extensions.get_extension_for_class(x509.ExtendedKeyUsage).value)

    for node in NODES:
        assert usages(node) == {ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH}
        san = _cert(pki, node).extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        assert tls.NODE_SERVER_NAME in san.get_values_for_type(x509.DNSName)
    for name in ("admin", "client"):
        assert usages(name) == {ExtendedKeyUsageOID.CLIENT_AUTH}


def test_reserved_and_duplicate_names_are_rejected(tmp_path):
    for bad in (["n1", "admin"], ["client", "n2"], ["n1", "n1"], []):
        with pytest.raises(ValueError):
            tls.generate_pki(tmp_path / "x", bad)


def test_missing_certificate_files_say_how_to_create_them(tmp_path):
    with pytest.raises(tls.TlsError, match=r"python -m ledgernet\.net\.tls generate"):
        tls.load_tls(tmp_path, "n1")


def test_command_line_generates_and_reports(tmp_path, capsys):
    assert tls.main(["generate", str(tmp_path / "p"), "n1", "n2"]) == 0
    assert "n1, n2, admin, client" in capsys.readouterr().out
    assert (tmp_path / "p" / "ca.pem").exists()
    assert tls.main(["generate", str(tmp_path / "q"), "admin"]) == 2


# ---- who the handshake lets in


@pytest.fixture
async def server(pki):
    """A real gRPC server using n1's certificate whose only method answers with the caller's certificate name."""

    async def who(request, context):
        return (tls.peer_identity(context) or "NONE").encode()

    srv = grpc.aio.server()
    srv.add_generic_rpc_handlers(
        [grpc.method_handlers_generic_handler("test", {"Who": grpc.unary_unary_rpc_method_handler(who)})]
    )
    port = srv.add_secure_port("127.0.0.1:0", tls.load_tls(pki, "n1").server_credentials())
    await srv.start()
    yield port
    await srv.stop(0)


async def _who(port, channel):
    async with channel:
        return (await channel.unary_unary("/test/Who")(b"", timeout=3)).decode()


@pytest.mark.parametrize("name", [*NODES, "admin", "client"])
async def test_every_member_is_let_in_and_identified_by_its_certificate(server, pki, name):
    channel = tls.load_tls(pki, name).secure_channel(f"127.0.0.1:{server}")
    assert await _who(server, channel) == name


async def test_a_server_is_found_by_hostname_too_because_it_is_verified_by_name_not_address(server, pki):
    channel = tls.load_tls(pki, "client").secure_channel(f"localhost:{server}")
    assert await _who(server, channel) == "client"


async def test_a_certificate_from_another_ca_is_refused_at_the_handshake(server, pki, other_pki):
    ca_of_the_cluster = tls.load_ca(pki)
    stranger = tls.TlsSetup(
        ca_of_the_cluster, tls.load_identity(other_pki, "n2")
    )  # trusts the server, but is not trusted
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _who(server, stranger.secure_channel(f"127.0.0.1:{server}"))
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE


async def test_a_client_that_does_not_trust_the_servers_ca_refuses_to_connect(server, pki, other_pki):
    wrong_ca = tls.TlsSetup(tls.load_ca(other_pki), tls.load_identity(pki, "client"))
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _who(server, wrong_ca.secure_channel(f"127.0.0.1:{server}"))
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE


async def test_a_plaintext_client_is_refused(server):
    with pytest.raises(grpc.aio.AioRpcError) as refused:
        await _who(server, grpc.aio.insecure_channel(f"127.0.0.1:{server}"))
    assert refused.value.code() == grpc.StatusCode.UNAVAILABLE


# ---- the cluster config section


def _doc(**extra):
    doc = {"genesis": "g.json", "nodes": [{"id": "n1", "host": "127.0.0.1", "port": 50051, "data_dir": "d"}]}
    return {**doc, **extra}


def test_config_without_a_tls_section_means_no_tls():
    assert parse_cluster_config(_doc()).tls_dir is None


def test_config_tls_section_gives_the_certificate_directory():
    assert parse_cluster_config(_doc(tls={"dir": "pki"})).tls_dir == "pki"


@pytest.mark.parametrize("bad", ["pki", {"dir": ""}, {"dir": 5}, {}, {"dir": "pki", "extra": 1}])
def test_malformed_tls_section_is_rejected(bad):
    with pytest.raises(ValueError, match="tls"):
        parse_cluster_config(_doc(tls=bad))
