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
        "leader_commit": 1,
    })
    assert response == {"term": 1, "success": True}
    assert node.log == [RaftEntry(1, 1, b"checkpoint-event")]
    assert node.commit_index == 1


def test_append_entries_rejects_leader_spoofing_and_malformed_commands():
    _, rpc = handler()
    with pytest.raises(PeerAuthenticationError, match="leader ID"):
        rpc("node-a", {
            "rpc": "append_entries", "term": 1, "leader_id": "node-c",
            "previous_index": 0, "previous_term": 0, "entries": [],
            "leader_commit": 0,
        })
    with pytest.raises(PeerProtocolError, match="base64"):
        rpc("node-a", {
            "rpc": "append_entries", "term": 1, "leader_id": "node-a",
            "previous_index": 0, "previous_term": 0,
            "entries": [{"index": 1, "term": 1, "command_b64": "not-base64"}],
            "leader_commit": 0,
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
    transport = RecordingTransport({"term": 3, "success": True})
    client = RaftPeerRPCClient(transport)
    response = client.append_entries(
        "node-b", "localhost", 9000, term=3, previous_index=0,
        previous_term=0, entries=(RaftEntry(1, 3, b"replicate-me"),),
        leader_commit=1,
    )
    assert response.term == 3
    assert response.success is True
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
