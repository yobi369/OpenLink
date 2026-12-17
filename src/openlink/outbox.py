"""At-least-once delivery outbox dispatcher.

The receiver MUST enforce idempotency_key atomically with its own side effect.
This module cannot make a remote side effect and local SQLite acknowledgement
one distributed transaction.
"""
from __future__ import annotations

from collections.abc import Callable

from .storage import SQLiteCheckpointStore


def dispatch_outbox_batch(
    store: SQLiteCheckpointStore,
    sender: Callable[[str, bytes, str], None],
    worker_id: str,
    *,
    now: int,
    lease_seconds: int,
    limit: int = 10,
) -> tuple[int, int]:
    """Dispatch leased records; return (acknowledged, retried).

    The stable idempotency key is sent on every attempt. If the process dies
    after the remote side effect and before acknowledgement, a later worker
    resends the same key and relies on receiver-side deduplication.
    """
    acknowledged = 0
    retried = 0
    for record in store.claim_outbox(
        worker_id, now=now, lease_seconds=lease_seconds, limit=limit,
    ):
        try:
            sender(record.destination, record.protected_payload, record.idempotency_key)
        except Exception as exc:
            store.release_outbox(record.message_id, worker_id, str(exc))
            retried += 1
        else:
            store.acknowledge_outbox(record.message_id, worker_id)
            acknowledged += 1
    return acknowledged, retried
