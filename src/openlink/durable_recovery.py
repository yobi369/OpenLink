"""Cursor-safe orchestration of durable federated recovery.

The caller supplies the complete immutable event schedule on every invocation.
The store binds a checkpoint to that schedule with a SHA-256 digest and commits
the next-unapplied event index in the same transaction as the checkpoint.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from .federation import FederationRegistry
from .recovery import (
    FederationFailureEvent, FederationRecoveryResult, run_federation_recovery,
)
from .relay import FederatedMessage
from .storage import SQLiteCheckpointStore
from .security import (
    SignedEventSchedule, _event_schedule_identity,
    _verify_previously_accepted_event_schedule, authorize_event_schedule,
    verify_event_schedule,
)
from .topology import NetworkTopology


@dataclass(frozen=True, slots=True)
class DurableRecoveryOutcome:
    """Result plus the committed local checkpoint version and event cursor."""

    result: FederationRecoveryResult
    checkpoint_version: int
    next_event_index: int
    resumed: bool


def event_schedule_digest(events: tuple[FederationFailureEvent, ...]) -> str:
    """Return a stable digest for the complete ordered failure-event schedule."""
    if not isinstance(events, tuple) or any(
        not isinstance(event, FederationFailureEvent) for event in events
    ):
        raise TypeError("events must be a tuple of FederationFailureEvent values")
    if tuple(sorted(events, key=lambda item: item.step)) != events:
        raise ValueError("events must be ordered by non-decreasing step")
    canonical = [
        {
            "step": event.step,
            "event_type": event.event_type,
            "target": event.target,
            "peer": event.peer,
        }
        for event in events
    ]
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _cursor_after(checkpoint_step: int, events: tuple[FederationFailureEvent, ...]) -> int:
    """Count the prefix of events already applied through checkpoint_step."""
    cursor = 0
    while cursor < len(events) and events[cursor].step <= checkpoint_step:
        cursor += 1
    return cursor


def run_durable_federation_recovery(
    store: SQLiteCheckpointStore,
    topology: NetworkTopology,
    registry: FederationRegistry,
    message: FederatedMessage,
    events: tuple[FederationFailureEvent, ...] = (),
    *,
    max_step: int | None = None,
    protected_outbox_payload: bytes | None = None,
) -> DurableRecoveryOutcome:
    """Run or resume recovery using the full immutable event schedule.

    The checkpoint, next-unapplied event index, schedule digest, and delivery
    receipt are committed atomically. A restart must present the same full
    schedule; callers must not manually slice events or guess the cursor.
    """
    digest = event_schedule_digest(events)
    if any(event.step < message.created_step for event in events):
        raise ValueError("event schedule cannot contain events before message creation")

    stored = store.load(message.message_id)
    resumed = stored is not None
    if stored is None:
        result = run_federation_recovery(
            topology, registry, message, events=events, max_step=max_step,
        )
        cursor = _cursor_after(result.checkpoint.last_step, events)
        version = store.save(
            result.checkpoint,
            expected_version=None,
            event_cursor=cursor,
            delivered=result.delivered,
            event_schedule_hash=digest,
            outbox_destination=message.destination if result.delivered and protected_outbox_payload is not None else None,
            protected_outbox_payload=protected_outbox_payload if result.delivered else None,
            outbox_idempotency_key=message.message_id if result.delivered and protected_outbox_payload is not None else None,
        )
        return DurableRecoveryOutcome(result, version, cursor, False)

    if stored.event_schedule_hash is None:
        raise ValueError(
            "stored checkpoint has no event schedule identity; explicit migration is required"
        )
    if stored.event_schedule_hash != digest:
        raise ValueError("event schedule does not match the durable checkpoint")
    if stored.event_cursor > len(events):
        raise ValueError("stored event cursor exceeds the supplied event schedule")

    expected_cursor = _cursor_after(stored.checkpoint.last_step, events)
    if stored.event_cursor != expected_cursor:
        raise ValueError("stored event cursor is inconsistent with checkpoint progress")

    if stored.delivered:
        result = run_federation_recovery(
            topology, registry, message, events=(), seen_message_ids=stored.seen_message_ids,
            checkpoint=stored.checkpoint,
        )
        return DurableRecoveryOutcome(result, stored.version, stored.event_cursor, True)

    result = run_federation_recovery(
        topology,
        registry,
        message,
        events=events[stored.event_cursor:],
        seen_message_ids=stored.seen_message_ids,
        checkpoint=stored.checkpoint,
        max_step=max_step,
    )
    cursor = _cursor_after(result.checkpoint.last_step, events)
    version = store.save(
        result.checkpoint,
        expected_version=stored.version,
        event_cursor=cursor,
        delivered=result.delivered,
        event_schedule_hash=digest,
        outbox_destination=message.destination if result.delivered and protected_outbox_payload is not None else None,
        protected_outbox_payload=protected_outbox_payload if result.delivered else None,
        outbox_idempotency_key=message.message_id if result.delivered and protected_outbox_payload is not None else None,
    )
    return DurableRecoveryOutcome(result, version, cursor, True)



def run_authenticated_durable_federation_recovery(
    store: SQLiteCheckpointStore,
    topology: NetworkTopology,
    registry: FederationRegistry,
    message: FederatedMessage,
    envelope: SignedEventSchedule,
    trusted_public_keys: dict[str, bytes],
    producer_authorizations: dict[str, frozenset[str]],
    *,
    now: int,
    max_step: int | None = None,
    protected_outbox_payload: bytes | None = None,
) -> DurableRecoveryOutcome:
    """Authenticate, anti-replay-check, and durably execute a signed event schedule.

    The producer's monotonic sequence is persisted before execution. Repeating the
    identical envelope after a crash is allowed; reusing a sequence for different
    content or presenting an older sequence is rejected.
    """
    digest = _event_schedule_identity(envelope)
    previously_accepted = store.has_authenticated_schedule(
        envelope.producer_id, envelope.sequence, digest,
    )
    verified_digest = (
        _verify_previously_accepted_event_schedule(
            envelope, trusted_public_keys, now=now,
        )
        if previously_accepted
        else verify_event_schedule(envelope, trusted_public_keys, now=now)
    )
    if verified_digest != digest:
        raise ValueError("signed event schedule identity mismatch")
    authorize_event_schedule(envelope, producer_authorizations)
    store.accept_authenticated_schedule(envelope.producer_id, envelope.sequence, digest)
    return run_durable_federation_recovery(
        store, topology, registry, message, envelope.events, max_step=max_step,
        protected_outbox_payload=protected_outbox_payload,
    )
