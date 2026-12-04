"""Authenticated encryption for payloads persisted in the delivery outbox.

Keys are supplied by the caller and must be held in a KMS or protected secret
store. This module never persists encryption keys.
"""
from __future__ import annotations

import hashlib
import secrets

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class PayloadProtectionError(ValueError):
    """Outbox payload could not be authenticated or decrypted."""


def _associated_data(message_id: str, destination: str) -> bytes:
    if not isinstance(message_id, str) or not message_id.strip():
        raise ValueError("message_id must not be empty")
    if not isinstance(destination, str) or not destination.strip():
        raise ValueError("destination must not be empty")
    return message_id.encode("utf-8") + b"\x00" + destination.encode("utf-8")


def protect_outbox_payload(
    payload: bytes, key: bytes, message_id: str, destination: str,
) -> bytes:
    """Encrypt with AES-256-GCM; output is 12-byte nonce followed by ciphertext/tag."""
    if not isinstance(payload, bytes):
        raise TypeError("payload must be bytes")
    if not isinstance(key, bytes) or len(key) != 32:
        raise ValueError("key must contain exactly 32 bytes for AES-256-GCM")
    nonce = secrets.token_bytes(12)
    return nonce + AESGCM(key).encrypt(
        nonce, payload, _associated_data(message_id, destination),
    )


def unprotect_outbox_payload(
    protected_payload: bytes, key: bytes, message_id: str, destination: str,
) -> bytes:
    """Authenticate and decrypt an outbox payload with its bound routing metadata."""
    if not isinstance(protected_payload, bytes) or len(protected_payload) < 28:
        raise PayloadProtectionError("protected payload is truncated")
    if not isinstance(key, bytes) or len(key) != 32:
        raise ValueError("key must contain exactly 32 bytes for AES-256-GCM")
    nonce, ciphertext = protected_payload[:12], protected_payload[12:]
    try:
        return AESGCM(key).decrypt(
            nonce, ciphertext, _associated_data(message_id, destination),
        )
    except InvalidTag as exc:
        raise PayloadProtectionError("payload authentication failed") from exc
