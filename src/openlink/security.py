"""Authenticated federation event schedules using Ed25519 signatures.

This module authenticates schedule origin and integrity. It does not establish
that a producer is authorized to control a particular domain; authorization must
be checked separately against federation policy.
"""
from __future__ import annotations

import json
import hashlib
from dataclasses import dataclass
from typing import Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey, Ed25519PublicKey,
)

from .recovery import FederationFailureEvent


class EventAuthenticationError(ValueError):
    """A signed event schedule failed identity, signature, time, or replay checks."""


@dataclass(frozen=True, slots=True)
class SignedEventSchedule:
    producer_id: str
    sequence: int
    issued_at: int
    expires_at: int
    events: tuple[FederationFailureEvent, ...]
    signature: bytes


def _canonical(
    producer_id: str,
    sequence: int,
    issued_at: int,
    expires_at: int,
    events: tuple[FederationFailureEvent, ...],
) -> bytes:
    if not isinstance(producer_id, str) or not producer_id.strip():
        raise ValueError("producer_id must not be empty")
    for name, value in (("sequence", sequence), ("issued_at", issued_at), ("expires_at", expires_at)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} must be a non-negative integer")
    if sequence < 1:
        raise ValueError("sequence must be positive")
    if expires_at <= issued_at:
        raise ValueError("expires_at must be later than issued_at")
    if not isinstance(events, tuple) or any(
        not isinstance(event, FederationFailureEvent) for event in events
    ):
        raise TypeError("events must be a tuple of FederationFailureEvent values")
    if tuple(sorted(events, key=lambda item: item.step)) != events:
        raise ValueError("events must be ordered by non-decreasing step")
    document = {
        "schema": "openlink.event-schedule.v1",
        "producer_id": producer_id,
        "sequence": sequence,
        "issued_at": issued_at,
        "expires_at": expires_at,
        "events": [
            {"step": e.step, "event_type": e.event_type, "target": e.target, "peer": e.peer}
            for e in events
        ],
    }
    return json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sign_event_schedule(
    producer_id: str,
    sequence: int,
    issued_at: int,
    expires_at: int,
    events: tuple[FederationFailureEvent, ...],
    private_key: bytes,
) -> SignedEventSchedule:
    """Sign a canonical event schedule with a 32-byte Ed25519 private key."""
    if not isinstance(private_key, bytes) or len(private_key) != 32:
        raise ValueError("private_key must contain exactly 32 raw Ed25519 private-key bytes")
    payload = _canonical(producer_id, sequence, issued_at, expires_at, events)
    signature = Ed25519PrivateKey.from_private_bytes(private_key).sign(payload)
    return SignedEventSchedule(producer_id, sequence, issued_at, expires_at, events, signature)



def _event_schedule_identity(envelope: SignedEventSchedule) -> str:
    """Calculate the signed envelope identity before checking its time window."""
    payload = _canonical(
        envelope.producer_id, envelope.sequence, envelope.issued_at,
        envelope.expires_at, envelope.events,
    )
    return hashlib.sha256(payload).hexdigest()


def _verify_event_schedule(
    envelope: SignedEventSchedule,
    trusted_public_keys: Mapping[str, bytes],
    *,
    now: int,
    allow_expired: bool,
) -> str:
    """Verify producer trust, signature and validity window; return content digest."""
    if not isinstance(envelope, SignedEventSchedule):
        raise TypeError("envelope must be a SignedEventSchedule")
    if isinstance(now, bool) or not isinstance(now, int) or now < 0:
        raise ValueError("now must be a non-negative integer")
    key = trusted_public_keys.get(envelope.producer_id)
    if key is None:
        raise EventAuthenticationError("event producer is not trusted")
    if not isinstance(key, bytes) or len(key) != 32:
        raise ValueError("trusted Ed25519 public keys must contain exactly 32 bytes")
    if now < envelope.issued_at or (now >= envelope.expires_at and not allow_expired):
        raise EventAuthenticationError("event schedule is outside its validity window")
    if not isinstance(envelope.signature, bytes) or len(envelope.signature) != 64:
        raise EventAuthenticationError("event schedule signature has an invalid encoding")
    payload = _canonical(
        envelope.producer_id, envelope.sequence, envelope.issued_at,
        envelope.expires_at, envelope.events,
    )
    try:
        Ed25519PublicKey.from_public_bytes(key).verify(envelope.signature, payload)
    except (InvalidSignature, ValueError) as exc:
        raise EventAuthenticationError("event schedule signature is invalid") from exc
    return hashlib.sha256(payload).hexdigest()




def verify_event_schedule(
    envelope: SignedEventSchedule,
    trusted_public_keys: Mapping[str, bytes],
    *,
    now: int,
) -> str:
    """Verify trust, signature and current validity window; return content digest."""
    return _verify_event_schedule(
        envelope, trusted_public_keys, now=now, allow_expired=False,
    )


def _verify_previously_accepted_event_schedule(
    envelope: SignedEventSchedule,
    trusted_public_keys: Mapping[str, bytes],
    *,
    now: int,
) -> str:
    """Verify a previously accepted immutable schedule during crash recovery."""
    return _verify_event_schedule(
        envelope, trusted_public_keys, now=now, allow_expired=True,
    )


def authorize_event_schedule(
    envelope: SignedEventSchedule,
    producer_authorizations: Mapping[str, frozenset[str]],
) -> None:
    """Enforce explicit producer scope over every event target and peer resource."""
    allowed = producer_authorizations.get(envelope.producer_id)
    if not isinstance(allowed, frozenset) or any(
        not isinstance(item, str) or not item.strip() for item in allowed
    ):
        raise EventAuthenticationError("event producer has no valid resource authorization")
    for event in envelope.events:
        resources = (event.target,) if event.peer is None else (event.target, event.peer)
        if any(resource not in allowed for resource in resources):
            raise EventAuthenticationError(
                f"producer is not authorized to modify event resource: {event.target}"
            )
