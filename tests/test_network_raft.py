import base64
import ssl

import pytest

from openlink.network_raft import RaftPeerRPCClient, RaftPeerRPCHandler
from openlink.raft import RaftEntry, RaftNode
from openlink.transport import (
    PeerAuthenticationError,
    PeerProtocolError,
    TLSJSONPeerTransport,
)


def handler():
    node = RaftNode("node-b")
    return node, RaftPeerRPCHandler(node, {"node-a", "node-b", "node-c"})


def test_request_vote_requires_authenticated_candidate_identity():
    node, rpc = handler()
    response = rpc("node-a", {
        "rpc": "request_vote", "term": 1, "candidate_id": "node-a",
        "last_log_index": 0, "last_log_term": 0,
    })
    assert response == {"term": 1, "vote_granted": True}
    assert node.voted_for == "node-a"

    denied = rpc("node-c", {
        "rpc": "request_vote", "term": 1, "candidate_id": "node-c",
        "last_log_index": 0, "last_log_term": 0,
    })
    assert denied == {"term": 1, "vote_granted": False}


def test_request_vote_rejects_sender_spoofing_and_unknown_members():
    _, rpc = handler()
    with pytest.raises(PeerAuthenticationError, match="candidate ID"):
        rpc("node-a", {
            "rpc": "request_vote", "term": 1, "candidate_id": "node-c",
            "last_log_index": 0, "last_log_term": 0,
        })
    with pytest.raises(PeerAuthenticationError, match="authorized"):
        rpc("intruder", {
            "rpc": "request_vote", "term": 1, "candidate_id": "intruder",
            "last_log_index": 0, "last_log_term": 0,
        })


def test_append_entries_applies_authenticated_leader_log_and_commit():
    node, rpc = handler()
    response = rpc("node-a", {
        "rpc": "append_entries", "term": 1, "leader_id": "node-a",
        "previous_index": 0, "previous_term": 0,
        "entries": [{
            "index": 1, "term": 1,
            "command_b64": base64.b64encode(b"checkpoint-event").decode("ascii"),
        }],
        "leader_commit": 1, "replace_log": False,
    })
    assert response == {"term": 1, "success": True, "conflict_index": None}
    assert node.log == [RaftEntry(1, 1, b"checkpoint-event")]
    assert node.commit_index == 1


def test_replace_log_reconciles_only_uncommitted_suffixes():
    node, rpc = handler()
    first = base64.b64encode(b"committed").decode("ascii")
    second = base64.b64encode(b"uncommitted-tail").decode("ascii")
    initial = {
        "rpc": "append_entries", "term": 1, "leader_id": "node-a",
        "previous_index": 0, "previous_term": 0,
        "entries": [
            {"index": 1, "term": 1, "command_b64": first},
            {"index": 2, "term": 1, "command_b64": second},
        ],
        "leader_commit": 1, "replace_log": False,
    }
    assert rpc("node-a", initial)["success"] is True
    assert node.commit_index == 1

    replacement = {
        "rpc": "append_entries", "term": 2, "leader_id": "node-a",
        "previous_index": 0, "previous_term": 0,
        "entries": [{"index": 1, "term": 1, "command_b64": first}],
        "leader_commit": 1, "replace_log": True,
    }
    assert rpc("node-a", replacement)["success"] is True
    assert len(node.log) == 1
    assert node.commit_index == 1

    node.log.append(RaftEntry(2, 2, b"committed-too"))
    node.commit_index = 2
    node._persist()
    replacement["term"] = 3
    assert rpc("node-a", replacement)["success"] is False
    assert len(node.log) == 2
    assert node.commit_index == 2


def test_append_entries_returns_conflict_index_for_short_and_mismatched_logs():
    node, rpc = handler()
    encoded = lambda value: base64.b64encode(value).decode("ascii")
    entries = [
        {"index": 1, "term": 1, "command_b64": encoded(b"one")},
        {"index": 2, "term": 1, "command_b64": encoded(b"two")},
        {"index": 3, "term": 2, "command_b64": encoded(b"three")},
        {"index": 4, "term": 2, "command_b64": encoded(b"four")},
    ]
    accepted = rpc("node-a", {
        "rpc": "append_entries", "term": 2, "leader_id": "node-a",
        "previous_index": 0, "previous_term": 0,
        "entries": entries, "leader_commit": 0, "replace_log": False,
    })
    assert accepted["success"] is True

    mismatch = rpc("node-a", {
        "rpc": "append_entries", "term": 2, "leader_id": "node-a",
        "previous_index": 4, "previous_term": 1,
        "entries": [], "leader_commit": 0, "replace_log": False,
    })
    assert mismatch == {"term": 2, "success": False, "conflict_index": 3}

    too_short = rpc("node-a", {
        "rpc": "append_entries", "term": 2, "leader_id": "node-a",
        "previous_index": 7, "previous_term": 2,
        "entries": [], "leader_commit": 0, "replace_log": False,
    })
    assert too_short == {"term": 2, "success": False, "conflict_index": 5}


def test_append_entries_conflict_still_records_term_and_steps_down_candidate():
    node, rpc = handler()
    node.current_term = 3
    node.role = "candidate"
    node.voted_for = "node-b"
    node.log = [RaftEntry(1, 2, b"local")]
    node._persist()

    response = rpc("node-a", {
        "rpc": "append_entries", "term": 4, "leader_id": "node-a",
        "previous_index": 2, "previous_term": 4,
        "entries": [], "leader_commit": 0, "replace_log": False,
    })
    assert response == {"term": 4, "success": False, "conflict_index": 2}
    assert node.current_term == 4
    assert node.voted_for is None
    assert node.role == "follower"
    assert node.leader_id == "node-a"

    node.role = "candidate"
    node.voted_for = "node-b"
    node._persist()
    response = rpc("node-a", {
        "rpc": "append_entries", "term": 4, "leader_id": "node-a",
        "previous_index": 2, "previous_term": 4,
        "entries": [], "leader_commit": 0, "replace_log": False,
    })
    assert response["success"] is False
    assert node.role == "follower"
    assert node.voted_for == "node-b"


def test_append_entries_rejects_leader_spoofing_and_malformed_commands():
    _, rpc = handler()
    with pytest.raises(PeerAuthenticationError, match="leader ID"):
        rpc("node-a", {
            "rpc": "append_entries", "term": 1, "leader_id": "node-c",
            "previous_index": 0, "previous_term": 0, "entries": [],
            "leader_commit": 0, "replace_log": False,
        })
    with pytest.raises(PeerProtocolError, match="base64"):
        rpc("node-a", {
            "rpc": "append_entries", "term": 1, "leader_id": "node-a",
            "previous_index": 0, "previous_term": 0,
            "entries": [{"index": 1, "term": 1, "command_b64": "not-base64"}],
            "leader_commit": 0, "replace_log": False,
        })


class RecordingTransport(TLSJSONPeerTransport):
    def __init__(self, response):
        client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.verify_mode = ssl.CERT_REQUIRED
        super().__init__(
            "node-a", client_context=client, server_context=server,
            allowed_peer_ids={"node-b"},
        )
        self.response = response
        self.last_request = None

    def request(self, peer_id, host, port, payload):
        self.last_request = (peer_id, host, port, payload)
        return self.response


def test_rpc_client_encodes_request_vote_and_validates_response():
    transport = RecordingTransport({"term": 2, "vote_granted": True})
    client = RaftPeerRPCClient(transport)
    response = client.request_vote(
        "node-b", "localhost", 9000, term=2, last_log_index=4, last_log_term=2,
    )
    assert response.term == 2
    assert response.vote_granted is True
    assert transport.last_request[3] == {
        "rpc": "request_vote", "term": 2, "candidate_id": "node-a",
        "last_log_index": 4, "last_log_term": 2,
    }


def test_rpc_client_encodes_append_entries_and_rejects_malformed_response():
    transport = RecordingTransport({"term": 3, "success": True, "conflict_index": None})
    client = RaftPeerRPCClient(transport)
    response = client.append_entries(
        "node-b", "localhost", 9000, term=3, previous_index=0,
        previous_term=0, entries=(RaftEntry(1, 3, b"replicate-me"),),
        leader_commit=1,
    )
    assert response.term == 3
    assert response.success is True
    assert response.conflict_index is None
    assert transport.last_request[3]["entries"] == [{
        "index": 1, "term": 3,
        "command_b64": base64.b64encode(b"replicate-me").decode("ascii"),
    }]

    transport.response = {"term": 3, "success": "yes"}
    with pytest.raises(PeerProtocolError, match="malformed"):
        client.append_entries(
            "node-b", "localhost", 9000, term=3, previous_index=0,
            previous_term=0, entries=(), leader_commit=0,
        )


def test_authenticated_tls_carries_real_request_vote_rpc(tmp_path):
    import socket
    import threading
    from datetime import datetime, timedelta, timezone

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    from openlink.network_raft import RaftPeerRPCClient, RaftPeerRPCHandler
    from openlink.transport import TLSJSONPeerTransport
    from test_transport import _issue_test_certificate

    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "OpenLink RPC test CA")])
    now = datetime.now(timezone.utc)
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name).issuer_name(ca_name)
        .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=1), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    ca_path = tmp_path / "rpc-test-ca.pem"
    ca_path.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    cert_a, key_a = _issue_test_certificate(
        tmp_path, "rpc-node-a", "node-a", ca_key, ca_name,
    )
    cert_b, key_b = _issue_test_certificate(
        tmp_path, "rpc-node-b", "node-b", ca_key, ca_name,
    )

    client_a = ssl.create_default_context(cafile=str(ca_path))
    client_a.load_cert_chain(str(cert_a), str(key_a))
    server_b = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_b.load_cert_chain(str(cert_b), str(key_b))
    server_b.load_verify_locations(cafile=str(ca_path))
    server_b.verify_mode = ssl.CERT_REQUIRED
    unused_server_a = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    unused_server_a.load_cert_chain(str(cert_a), str(key_a))
    unused_server_a.load_verify_locations(cafile=str(ca_path))
    unused_server_a.verify_mode = ssl.CERT_REQUIRED

    transport_a = TLSJSONPeerTransport(
        "node-a", client_context=client_a, server_context=unused_server_a,
        allowed_peer_ids={"node-b"}, timeout=3,
    )
    transport_b = TLSJSONPeerTransport(
        "node-b", client_context=ssl.create_default_context(cafile=str(ca_path)),
        server_context=server_b, allowed_peer_ids={"node-a"}, timeout=3,
    )
    follower = RaftNode("node-b")
    handler = RaftPeerRPCHandler(follower, {"node-a", "node-b"})
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    _, port = listener.getsockname()
    failures = []

    def serve():
        try:
            connection, _ = listener.accept()
            transport_b.serve_connection(connection, handler)
        except Exception as exc:
            failures.append(exc)
        finally:
            listener.close()

    worker = threading.Thread(target=serve, daemon=True)
    worker.start()
    try:
        result = RaftPeerRPCClient(transport_a).request_vote(
            "node-b", "localhost", port, term=1,
            last_log_index=0, last_log_term=0,
        )
    finally:
        worker.join(timeout=5)
    assert not worker.is_alive()
    assert failures == []
    assert result.vote_granted is True
    assert follower.voted_for == "node-a"
