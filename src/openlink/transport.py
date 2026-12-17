"""Mutually authenticated, bounded JSON RPC over TLS for OpenLink peers.

This module supplies a transport primitive only. It does not yet connect the
Raft state machine to remote peers or provide consensus membership management.
Peer certificates must contain a URI SAN of the form
urn:openlink:peer:<peer-id> and be issued by an explicitly trusted CA.
"""
from __future__ import annotations

import json
import math
import re
import secrets
import socket
import ssl
import struct
from collections.abc import Callable, Collection, Mapping
from typing import Any

PROTOCOL_VERSION = 1
DEFAULT_MAX_FRAME_BYTES = 1_048_576
_PEER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_PEER_URI_PREFIX = "urn:openlink:peer:"


class PeerTransportError(RuntimeError):
    """Base class for authenticated peer transport failures."""


class PeerAuthenticationError(PeerTransportError):
    """The TLS peer certificate does not identify an authorized OpenLink peer."""


class PeerProtocolError(PeerTransportError):
    """A peer sent a malformed, oversized, or mismatched protocol frame."""


def _validate_peer_id(peer_id: str) -> str:
    if not isinstance(peer_id, str) or not _PEER_ID.fullmatch(peer_id):
        raise ValueError("peer_id must be 1-128 safe ASCII characters")
    return peer_id


def _read_exact(connection: socket.socket, length: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < length:
        chunk = connection.recv(length - len(chunks))
        if not chunk:
            raise PeerProtocolError("connection closed before frame was complete")
        chunks.extend(chunk)
    return bytes(chunks)


def send_frame(connection: socket.socket, document: Mapping[str, Any], *,
               max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES) -> None:
    """Write one UTF-8 JSON document with a four-byte network-order length."""
    if isinstance(max_frame_bytes, bool) or not isinstance(max_frame_bytes, int) or max_frame_bytes < 1:
        raise ValueError("max_frame_bytes must be a positive integer")
    try:
        payload = json.dumps(
            document, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise PeerProtocolError("frame must be finite JSON data") from exc
    if not payload or len(payload) > max_frame_bytes:
        raise PeerProtocolError("frame exceeds configured size limit")
    connection.sendall(struct.pack("!I", len(payload)) + payload)


def receive_frame(connection: socket.socket, *,
                  max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES) -> dict[str, Any]:
    """Read and validate one bounded UTF-8 JSON object."""
    if isinstance(max_frame_bytes, bool) or not isinstance(max_frame_bytes, int) or max_frame_bytes < 1:
        raise ValueError("max_frame_bytes must be a positive integer")
    length = struct.unpack("!I", _read_exact(connection, 4))[0]
    if length < 1 or length > max_frame_bytes:
        raise PeerProtocolError("invalid or oversized frame length")
    try:
        document = json.loads(_read_exact(connection, length))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PeerProtocolError("frame is not valid UTF-8 JSON") from exc
    if not isinstance(document, dict):
        raise PeerProtocolError("frame root must be a JSON object")
    return document


def peer_id_from_certificate(certificate: Mapping[str, Any]) -> str:
    """Extract exactly one OpenLink peer identity from a verified TLS certificate."""
    names = [
        value for kind, value in certificate.get("subjectAltName", ())
        if kind == "URI" and isinstance(value, str)
        and value.startswith(_PEER_URI_PREFIX)
    ]
    if len(names) != 1:
        raise PeerAuthenticationError("certificate must contain exactly one OpenLink peer URI SAN")
    try:
        return _validate_peer_id(names[0][len(_PEER_URI_PREFIX):])
    except ValueError as exc:
        raise PeerAuthenticationError("certificate contains an invalid peer identity") from exc


def validate_client_context(context: ssl.SSLContext) -> None:
    if context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname:
        raise ValueError("client TLS context must verify certificates and hostnames")


def validate_server_context(context: ssl.SSLContext) -> None:
    if context.verify_mode != ssl.CERT_REQUIRED:
        raise ValueError("server TLS context must require a verified client certificate")


class TLSJSONPeerTransport:
    """One-request-per-connection mutual-TLS transport with certificate identity pins."""

    def __init__(
        self,
        local_peer_id: str,
        *,
        client_context: ssl.SSLContext,
        server_context: ssl.SSLContext,
        allowed_peer_ids: Collection[str],
        timeout: float = 5.0,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None:
        self.local_peer_id = _validate_peer_id(local_peer_id)
        validate_client_context(client_context)
        validate_server_context(server_context)
        if not isinstance(allowed_peer_ids, (set, frozenset, tuple, list)):
            raise TypeError("allowed_peer_ids must be a concrete collection of peer IDs")
        self.allowed_peer_ids = frozenset(_validate_peer_id(item) for item in allowed_peer_ids)
        if self.local_peer_id in self.allowed_peer_ids:
            raise ValueError("a peer cannot authorize itself as a remote peer")
        if (not isinstance(timeout, (int, float)) or isinstance(timeout, bool)
                or not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("timeout must be a positive number")
        if isinstance(max_frame_bytes, bool) or not isinstance(max_frame_bytes, int) or max_frame_bytes < 1:
            raise ValueError("max_frame_bytes must be a positive integer")
        self.client_context = client_context
        self.server_context = server_context
        self.timeout = float(timeout)
        self.max_frame_bytes = max_frame_bytes

    def request(self, peer_id: str, host: str, port: int,
                payload: Mapping[str, Any]) -> dict[str, Any]:
        """Send one authenticated request and verify the response identity/correlation."""
        expected_peer = _validate_peer_id(peer_id)
        if expected_peer not in self.allowed_peer_ids:
            raise PeerAuthenticationError("target peer is not in the local allowlist")
        if not isinstance(host, str) or not host.strip():
            raise ValueError("host must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            raise ValueError("port must be between 1 and 65535")
        if not isinstance(payload, Mapping):
            raise TypeError("payload must be a mapping")
        request_id = secrets.token_hex(16)
        envelope = {
            "version": PROTOCOL_VERSION, "request_id": request_id,
            "sender": self.local_peer_id, "payload": dict(payload),
        }
        with socket.create_connection((host, port), timeout=self.timeout) as raw:
            with self.client_context.wrap_socket(raw, server_hostname=host) as connection:
                connection.settimeout(self.timeout)
                actual_peer = peer_id_from_certificate(connection.getpeercert())
                if actual_peer != expected_peer:
                    raise PeerAuthenticationError("connected certificate identity does not match target")
                send_frame(connection, envelope, max_frame_bytes=self.max_frame_bytes)
                response = receive_frame(connection, max_frame_bytes=self.max_frame_bytes)
        if (
            response.get("version") != PROTOCOL_VERSION
            or response.get("request_id") != request_id
            or response.get("sender") != expected_peer
            or not isinstance(response.get("payload"), dict)
        ):
            raise PeerProtocolError("response identity, version, or request correlation is invalid")
        return response["payload"]

    def serve_connection(
        self,
        raw_connection: socket.socket,
        handler: Callable[[str, dict[str, Any]], Mapping[str, Any]],
    ) -> None:
        """Authenticate and handle one accepted socket; caller owns the listener loop."""
        if not callable(handler):
            raise TypeError("handler must be callable")
        raw_connection.settimeout(self.timeout)
        with self.server_context.wrap_socket(raw_connection, server_side=True) as connection:
            connection.settimeout(self.timeout)
            sender = peer_id_from_certificate(connection.getpeercert())
            if sender not in self.allowed_peer_ids:
                raise PeerAuthenticationError("client certificate identity is not authorized")
            request = receive_frame(connection, max_frame_bytes=self.max_frame_bytes)
            if (
                request.get("version") != PROTOCOL_VERSION
                or not isinstance(request.get("request_id"), str)
                or not re.fullmatch(r"[0-9a-f]{32}", request["request_id"])
                or request.get("sender") != sender
                or not isinstance(request.get("payload"), dict)
            ):
                raise PeerProtocolError("request identity, version, or payload is invalid")
            result = handler(sender, request["payload"])
            if not isinstance(result, Mapping):
                raise TypeError("peer request handler must return a mapping")
            send_frame(connection, {
                "version": PROTOCOL_VERSION, "request_id": request["request_id"],
                "sender": self.local_peer_id, "payload": dict(result),
            }, max_frame_bytes=self.max_frame_bytes)
