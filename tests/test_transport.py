import json
import socket
import ssl
import struct

import pytest

from openlink.transport import (
    PeerAuthenticationError,
    PeerProtocolError,
    TLSJSONPeerTransport,
    peer_id_from_certificate,
    receive_frame,
    send_frame,
    validate_client_context,
    validate_server_context,
)


def test_frame_round_trip_uses_utf8_and_network_byte_order():
    left, right = socket.socketpair()
    try:
        send_frame(left, {"message": "héllo", "sequence": 4})
        assert receive_frame(right) == {"message": "héllo", "sequence": 4}
    finally:
        left.close()
        right.close()


def test_frame_rejects_oversized_length_before_reading_body():
    left, right = socket.socketpair()
    try:
        left.sendall(struct.pack("!I", 1025))
        with pytest.raises(PeerProtocolError, match="size limit"):
            receive_frame(right, max_frame_bytes=1024)
    finally:
        left.close()
        right.close()


def test_frame_rejects_non_object_json():
    left, right = socket.socketpair()
    try:
        payload = json.dumps(["not", "an", "object"]).encode()
        left.sendall(struct.pack("!I", len(payload)) + payload)
        with pytest.raises(PeerProtocolError, match="JSON object"):
            receive_frame(right)
    finally:
        left.close()
        right.close()


def test_frame_rejects_nan_and_non_json_values():
    left, right = socket.socketpair()
    try:
        with pytest.raises(PeerProtocolError, match="finite JSON"):
            send_frame(left, {"value": float("nan")})
    finally:
        left.close()
        right.close()


def test_frame_rejects_truncated_body():
    left, right = socket.socketpair()
    try:
        left.sendall(struct.pack("!I", 10) + b"{}")
        left.close()
        with pytest.raises(PeerProtocolError, match="closed"):
            receive_frame(right)
    finally:
        right.close()


def test_peer_certificate_requires_exactly_one_valid_openlink_uri_san():
    certificate = {"subjectAltName": (("URI", "urn:openlink:peer:node-2"),)}
    assert peer_id_from_certificate(certificate) == "node-2"
    with pytest.raises(PeerAuthenticationError, match="exactly one"):
        peer_id_from_certificate({"subjectAltName": (("DNS", "node-2"),)})
    with pytest.raises(PeerAuthenticationError, match="exactly one"):
        peer_id_from_certificate({
            "subjectAltName": (
                ("URI", "urn:openlink:peer:node-2"),
                ("URI", "urn:openlink:peer:node-3"),
            )
        })
    with pytest.raises(PeerAuthenticationError, match="invalid"):
        peer_id_from_certificate({
            "subjectAltName": (("URI", "urn:openlink:peer:bad peer"),)
        })


def test_tls_contexts_must_require_mutual_certificate_verification():
    insecure_client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    insecure_client.check_hostname = False
    insecure_client.verify_mode = ssl.CERT_NONE
    with pytest.raises(ValueError, match="verify certificates"):
        validate_client_context(insecure_client)

    insecure_server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with pytest.raises(ValueError, match="client certificate"):
        validate_server_context(insecure_server)


def test_transport_configuration_rejects_self_trust_and_invalid_limits():
    client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    client.check_hostname = True
    client.verify_mode = ssl.CERT_REQUIRED
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.verify_mode = ssl.CERT_REQUIRED

    with pytest.raises(ValueError, match="cannot authorize itself"):
        TLSJSONPeerTransport(
            "node-1", client_context=client, server_context=server,
            allowed_peer_ids={"node-1"},
        )
    with pytest.raises(ValueError, match="safe ASCII"):
        TLSJSONPeerTransport(
            "node-1", client_context=client, server_context=server,
            allowed_peer_ids={"bad peer"},
        )
    with pytest.raises(ValueError, match="positive integer"):
        TLSJSONPeerTransport(
            "node-1", client_context=client, server_context=server,
            allowed_peer_ids={"node-2"}, max_frame_bytes=0,
        )
