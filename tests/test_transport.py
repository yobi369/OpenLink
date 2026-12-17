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
        with pytest.raises(PeerProtocolError, match="oversized frame"):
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


def _issue_test_certificate(tmp_path, name, peer_id, ca_key, ca_name, *, is_ca=False):
    from datetime import datetime, timedelta, timezone

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.now(timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=is_ca, path_length=1 if is_ca else None), critical=True)
    )
    if not is_ca:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([
                x509.DNSName("localhost"),
                x509.UniformResourceIdentifier(f"urn:openlink:peer:{peer_id}"),
            ]),
            critical=False,
        )
    certificate = builder.sign(ca_key, hashes.SHA256())
    cert_path = tmp_path / f"{name}.pem"
    key_path = tmp_path / f"{name}-key.pem"
    cert_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ))
    return cert_path, key_path


def test_mutual_tls_peer_request_checks_both_certificate_identities(tmp_path):
    import threading

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    from openlink.transport import TLSJSONPeerTransport

    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "OpenLink test CA")])
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=1), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    ca_path = tmp_path / "test-ca.pem"
    ca_path.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))

    cert_a, key_a = _issue_test_certificate(
        tmp_path, "node-a", "node-a", ca_key, ca_name,
    )
    cert_b, key_b = _issue_test_certificate(
        tmp_path, "node-b", "node-b", ca_key, ca_name,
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
    unused_client_b = ssl.create_default_context(cafile=str(ca_path))
    unused_client_b.load_cert_chain(str(cert_b), str(key_b))

    transport_a = TLSJSONPeerTransport(
        "node-a", client_context=client_a, server_context=unused_server_a,
        allowed_peer_ids={"node-b"}, timeout=3,
    )
    transport_b = TLSJSONPeerTransport(
        "node-b", client_context=unused_client_b, server_context=server_b,
        allowed_peer_ids={"node-a"}, timeout=3,
    )

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    _, port = listener.getsockname()
    host = "localhost"
    failures = []

    def serve():
        try:
            connection, _ = listener.accept()
            transport_b.serve_connection(
                connection, lambda sender, payload: {
                    "authenticated_sender": sender, "echo": payload["value"],
                },
            )
        except Exception as exc:
            failures.append(exc)
        finally:
            listener.close()

    worker = threading.Thread(target=serve, daemon=True)
    worker.start()
    try:
        response = transport_a.request(
            "node-b", host, port, {"value": "replication-probe"},
        )
    finally:
        worker.join(timeout=5)
    assert not worker.is_alive()
    assert failures == []
    assert response == {
        "authenticated_sender": "node-a", "echo": "replication-probe",
    }
