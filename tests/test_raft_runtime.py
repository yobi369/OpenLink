import socket
import ssl
import time
from datetime import datetime, timedelta, timezone

import pytest

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from openlink.raft import NoQuorumError, RaftNode, SQLiteRaftStorage
from openlink.raft_runtime import PeerAddress, RaftNodeRuntime
from openlink.transport import TLSJSONPeerTransport


def _cluster_ca(tmp_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "OpenLink runtime test CA")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=1), critical=True)
        .sign(key, hashes.SHA256())
    )
    path = tmp_path / "runtime-ca.pem"
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return key, name, path


def _node_certificate(tmp_path, peer_id, ca_key, ca_name):
    from cryptography.x509.oid import ExtendedKeyUsageOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, peer_id)])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([
            ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH,
        ]), critical=False)
        .add_extension(x509.SubjectAlternativeName([
            x509.DNSName("localhost"),
            x509.UniformResourceIdentifier(f"urn:openlink:peer:{peer_id}"),
        ]), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    cert_path, key_path = tmp_path / f"{peer_id}.pem", tmp_path / f"{peer_id}-key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ))
    return cert_path, key_path


def _free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _runtime_set(tmp_path, *, election_timeout=(0.45, 0.75)):
    ids = ("node-a", "node-b", "node-c")
    ca_key, ca_name, ca_path = _cluster_ca(tmp_path)
    certs = {
        peer: _node_certificate(tmp_path, peer, ca_key, ca_name)
        for peer in ids
    }
    ports = {peer: _free_port() for peer in ids}
    runtimes = {}
    for peer in ids:
        client = ssl.create_default_context(cafile=str(ca_path))
        client.load_cert_chain(*map(str, certs[peer]))
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.load_cert_chain(*map(str, certs[peer]))
        server.load_verify_locations(cafile=str(ca_path))
        server.verify_mode = ssl.CERT_REQUIRED
        others = set(ids) - {peer}
        transport = TLSJSONPeerTransport(
            peer, client_context=client, server_context=server,
            allowed_peer_ids=others, timeout=0.5,
        )
        addresses = {
            other: PeerAddress("localhost", ports[other])
            for other in others
        }
        node = RaftNode(peer, storage=SQLiteRaftStorage(str(tmp_path / f"{peer}.sqlite")))
        runtimes[peer] = RaftNodeRuntime(
            node, transport, ("127.0.0.1", ports[peer]), addresses,
            election_timeout=election_timeout, heartbeat_interval=0.1,
            random_seed={"node-a": 1, "node-b": 2, "node-c": 3}[peer],
        )
    return runtimes


def _wait_until(predicate, timeout=6.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.025)
    return False


def _leader(runtimes):
    leaders = [runtime for runtime in runtimes.values() if runtime.node.role == "leader"]
    return leaders[0] if len(leaders) == 1 else None


def _stop_all(runtimes):
    for runtime in runtimes.values():
        runtime.stop()
        if runtime.node.storage is not None:
            runtime.node.storage.close()


def test_three_independent_tls_nodes_elect_replicate_and_commit(tmp_path):
    runtimes = _runtime_set(tmp_path)
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        leader = _leader(runtimes)
        entry = leader.propose(b"networked-commit-proof")
        assert entry.index == 1
        assert _wait_until(all_nodes_committed(runtimes, entry.index))
        for runtime in runtimes.values():
            assert runtime.node.log[0].command == b"networked-commit-proof"
            assert runtime.node.commit_index == 1
    finally:
        _stop_all(runtimes)


def all_nodes_committed(runtimes, index):
    return lambda: all(
        runtime.node.commit_index >= index
        and len(runtime.node.log) >= index
        for runtime in runtimes.values()
    )


def test_three_node_runtime_elects_replacement_after_leader_stops(tmp_path):
    runtimes = _runtime_set(tmp_path, election_timeout=(0.4, 0.65))
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        old_leader = _leader(runtimes)
        old_id = old_leader.node.node_id
        old_leader.stop()
        active = {key: value for key, value in runtimes.items() if key != old_id}
        assert _wait_until(lambda: _leader(active) is not None)
        replacement = _leader(active)
        assert replacement.node.node_id != old_id
        entry = replacement.propose(b"after-leader-failure")
        assert entry.index == 1
        assert _wait_until(lambda: all(
            runtime.node.commit_index == 1 for runtime in active.values()
        ))

        # Restart the failed node from its own SQLite state and verify catch-up.
        old_storage = old_leader.node.storage
        old_storage.close()
        old_leader.node.storage = None
        recovered_node = RaftNode(
            old_id, storage=SQLiteRaftStorage(str(tmp_path / f"{old_id}.sqlite")),
        )
        recovered_runtime = RaftNodeRuntime(
            recovered_node, old_leader.transport, old_leader.bind_address,
            old_leader.peers, election_timeout=(0.4, 0.65),
            heartbeat_interval=0.1, random_seed=7,
        )
        runtimes[old_id] = recovered_runtime
        recovered_runtime.start()
        assert _wait_until(lambda: (
            recovered_runtime.node.commit_index == 1
            and len(recovered_runtime.node.log) == 1
        ))
        assert recovered_runtime.node.log[0].command == b"after-leader-failure"
    finally:
        _stop_all(runtimes)


def test_runtime_requires_three_members_and_matching_peer_allowlist(tmp_path):
    ca_key, ca_name, ca_path = _cluster_ca(tmp_path)
    cert, key = _node_certificate(tmp_path, "node-a", ca_key, ca_name)
    client = ssl.create_default_context(cafile=str(ca_path))
    client.load_cert_chain(str(cert), str(key))
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(str(cert), str(key))
    server.load_verify_locations(cafile=str(ca_path))
    server.verify_mode = ssl.CERT_REQUIRED
    transport = TLSJSONPeerTransport(
        "node-a", client_context=client, server_context=server,
        allowed_peer_ids={"node-b"},
    )
    with pytest.raises(ValueError, match="exactly match"):
        RaftNodeRuntime(
            RaftNode("node-a"), transport, ("127.0.0.1", 0),
            {"node-c": ("localhost", 9003)},
        )
    with pytest.raises(ValueError, match="at least three"):
        RaftNodeRuntime(
            RaftNode("node-a"), transport, ("127.0.0.1", 0),
            {"node-b": ("localhost", 9002)},
        )
