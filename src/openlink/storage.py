"""SQLite persistence for payload-free federated relay checkpoints."""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from threading import RLock

from .federation import FederationDomain, PeeringAgreement
from .recovery import RecoveryCheckpoint
from .relay import RelayHopTrace


class CheckpointConflictError(RuntimeError):
    """A checkpoint update used a stale optimistic version."""


class DuplicateDeliveryError(RuntimeError):
    """A message ID already has a durable delivery receipt."""


class CorruptCheckpointError(RuntimeError):
    """Persisted checkpoint data cannot be decoded safely."""


@dataclass(frozen=True, slots=True)
class StoredRecoveryState:
    checkpoint: RecoveryCheckpoint
    version: int
    event_cursor: int
    seen_message_ids: frozenset[str]
    delivered: bool
    event_schedule_hash: str | None = None


@dataclass(frozen=True, slots=True)
class OutboxRecord:
    message_id: str
    destination: str
    protected_payload: bytes
    idempotency_key: str
    attempts: int
    lease_owner: str
    lease_until: int


def _encode(checkpoint: RecoveryCheckpoint) -> str:
    """Encode relay metadata only; payload bytes and secrets are never accepted."""
    value = {
        "message_id": checkpoint.message_id,
        "current_node": checkpoint.current_node,
        "completed_nodes": list(checkpoint.completed_nodes),
        "hop_trace": [
            {
                "step": hop.step, "from_node": hop.from_node, "to_node": hop.to_node,
                "from_domain": hop.from_domain, "to_domain": hop.to_domain,
                "crosses_domain_boundary": hop.crosses_domain_boundary,
                "authorized": hop.authorized, "reason": hop.reason,
            } for hop in checkpoint.hop_trace
        ],
        "first_failure_step": checkpoint.first_failure_step,
        "retry_count": checkpoint.retry_count,
        "route_changes": checkpoint.route_changes,
        "last_route": list(checkpoint.last_route) if checkpoint.last_route else None,
        "last_step": checkpoint.last_step,
        "domains": [
            {
                "domain_id": item.domain_id, "operator_id": item.operator_id,
                "enabled": item.enabled, "max_message_bytes": item.max_message_bytes,
            } for item in checkpoint.domains
        ],
        "agreements": [
            {
                "domain_a": item.domain_a, "domain_b": item.domain_b,
                "approved_by_a": item.approved_by_a, "approved_by_b": item.approved_by_b,
                "enabled": item.enabled, "max_message_bytes": item.max_message_bytes,
            } for item in checkpoint.agreements
        ],
        "link_states": [list(item) for item in checkpoint.link_states],
    }
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _decode(payload: str) -> RecoveryCheckpoint:
    try:
        value = json.loads(payload)
        return RecoveryCheckpoint(
            message_id=value["message_id"],
            current_node=value["current_node"],
            completed_nodes=tuple(value["completed_nodes"]),
            hop_trace=tuple(RelayHopTrace(**item) for item in value["hop_trace"]),
            first_failure_step=value["first_failure_step"],
            retry_count=value["retry_count"],
            route_changes=value["route_changes"],
            last_route=tuple(value["last_route"]) if value["last_route"] is not None else None,
            last_step=value["last_step"],
            domains=tuple(FederationDomain(**item) for item in value["domains"]),
            agreements=tuple(PeeringAgreement(**item) for item in value["agreements"]),
            link_states=tuple((item[0], item[1], item[2]) for item in value["link_states"]),
        )
    except (KeyError, TypeError, ValueError, json.JSONDecodeError, IndexError) as exc:
        raise CorruptCheckpointError("persisted checkpoint is invalid") from exc


class SQLiteCheckpointStore:
    """Transactional local checkpoint and deduplication store.

    SQLite is a single-host persistence mechanism, not a distributed queue or
    consensus system. Each save uses BEGIN IMMEDIATE and optimistic versioning.
    """

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)
        self._lock = RLock()
        self._connection = sqlite3.connect(
            self.database, timeout=10, isolation_level=None, check_same_thread=False
        )
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._connection.execute("PRAGMA synchronous = FULL")
        self._connection.execute("PRAGMA fullfsync = ON")
        self._connection.execute("PRAGMA checkpoint_fullfsync = ON")
        self._connection.execute("PRAGMA foreign_keys = ON")
        self._connection.execute("PRAGMA busy_timeout = 10000")
        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS relay_checkpoints (
                message_id TEXT PRIMARY KEY,
                version INTEGER NOT NULL CHECK(version > 0),
                event_cursor INTEGER NOT NULL CHECK(event_cursor >= 0),
                status TEXT NOT NULL CHECK(status IN ('active', 'delivered')),
                checkpoint_json TEXT NOT NULL,
                event_schedule_hash TEXT
            )
        """)
        columns = {row[1] for row in self._connection.execute("PRAGMA table_info(relay_checkpoints)")}
        if "event_schedule_hash" not in columns:
            self._connection.execute(
                "ALTER TABLE relay_checkpoints ADD COLUMN event_schedule_hash TEXT"
            )
        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS delivery_outbox (
                message_id TEXT PRIMARY KEY,
                destination TEXT NOT NULL,
                protected_payload BLOB NOT NULL,
                idempotency_key TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL CHECK(status IN ('pending', 'inflight', 'delivered')),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                lease_owner TEXT,
                lease_until INTEGER,
                last_error TEXT
            )
        """)
        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS authenticated_schedule_history (
                producer_id TEXT NOT NULL,
                sequence INTEGER NOT NULL CHECK(sequence > 0),
                schedule_digest TEXT NOT NULL,
                PRIMARY KEY(producer_id, sequence)
            )
        """)
        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS authenticated_schedule_sequences (
                producer_id TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL CHECK(sequence > 0),
                schedule_digest TEXT NOT NULL
            )
        """)
        self._connection.execute("""
            INSERT OR IGNORE INTO authenticated_schedule_history
                (producer_id, sequence, schedule_digest)
            SELECT producer_id, sequence, schedule_digest
            FROM authenticated_schedule_sequences
        """)
        self._connection.execute("""
            CREATE TABLE IF NOT EXISTS delivered_messages (
                message_id TEXT PRIMARY KEY,
                checkpoint_version INTEGER NOT NULL,
                delivered_step INTEGER NOT NULL
            )
        """)

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def __enter__(self) -> SQLiteCheckpointStore:
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def save(
        self,
        checkpoint: RecoveryCheckpoint,
        *,
        expected_version: int | None,
        event_cursor: int = 0,
        delivered: bool = False,
        event_schedule_hash: str | None = None,
        outbox_destination: str | None = None,
        protected_outbox_payload: bytes | None = None,
        outbox_idempotency_key: str | None = None,
    ) -> int:
        """Save a checkpoint; atomically add its dedup receipt when delivered.

        Use expected_version=None only for creation. Updates must use the version
        returned by a previous save/load. event_cursor is the next unapplied
        position in the caller-owned immutable event schedule.
        """
        if not isinstance(checkpoint, RecoveryCheckpoint):
            raise TypeError("checkpoint must be a RecoveryCheckpoint")
        if expected_version is not None and (
            isinstance(expected_version, bool)
            or not isinstance(expected_version, int) or expected_version < 1
        ):
            raise ValueError("expected_version must be a positive integer or None")
        if isinstance(event_cursor, bool) or not isinstance(event_cursor, int) or event_cursor < 0:
            raise ValueError("event_cursor must be a non-negative integer")
        if not isinstance(delivered, bool):
            raise TypeError("delivered must be boolean")
        if event_schedule_hash is not None and (
            not isinstance(event_schedule_hash, str)
            or len(event_schedule_hash) != 64
            or any(char not in "0123456789abcdef" for char in event_schedule_hash)
        ):
            raise ValueError("event_schedule_hash must be a lowercase SHA-256 hex digest")
        if delivered and checkpoint.current_node not in checkpoint.completed_nodes:
            raise ValueError("delivered checkpoint must include its current node")
        outbox_values = (outbox_destination, protected_outbox_payload, outbox_idempotency_key)
        if any(value is not None for value in outbox_values):
            if not delivered:
                raise ValueError("outbox handoff can only be committed with a delivered checkpoint")
            if not isinstance(outbox_destination, str) or not outbox_destination.strip():
                raise ValueError("outbox_destination must not be empty")
            if not isinstance(protected_outbox_payload, bytes) or not protected_outbox_payload:
                raise ValueError("protected_outbox_payload must be non-empty bytes")
            if not isinstance(outbox_idempotency_key, str) or not outbox_idempotency_key.strip():
                raise ValueError("outbox_idempotency_key must not be empty")
        payload = _encode(checkpoint)
        status = "delivered" if delivered else "active"

        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT version, status, event_cursor, event_schedule_hash FROM relay_checkpoints WHERE message_id = ?",
                    (checkpoint.message_id,),
                ).fetchone()
                current_version = row[0] if row else None
                current_status = row[1] if row else None
                current_cursor = row[2] if row else None
                current_schedule_hash = row[3] if row else None
                if current_status == "delivered":
                    raise DuplicateDeliveryError(
                        f"message already has a terminal delivery checkpoint: {checkpoint.message_id}"
                    )
                if current_schedule_hash is not None and event_schedule_hash != current_schedule_hash:
                    raise ValueError("event schedule hash cannot change for an existing checkpoint")
                if current_cursor is not None and event_cursor < current_cursor:
                    raise ValueError("event_cursor cannot move backwards")
                if current_version != expected_version:
                    raise CheckpointConflictError(
                        f"checkpoint version conflict: expected {expected_version}, found {current_version}"
                    )
                next_version = 1 if current_version is None else current_version + 1
                if delivered and connection.execute(
                    "SELECT 1 FROM delivered_messages WHERE message_id = ?",
                    (checkpoint.message_id,),
                ).fetchone():
                    raise DuplicateDeliveryError(
                        f"message already has a durable delivery receipt: {checkpoint.message_id}"
                    )
                connection.execute("""
                    INSERT INTO relay_checkpoints
                        (message_id, version, event_cursor, status, checkpoint_json, event_schedule_hash)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(message_id) DO UPDATE SET
                        version=excluded.version, event_cursor=excluded.event_cursor,
                        status=excluded.status, checkpoint_json=excluded.checkpoint_json,
                        event_schedule_hash=excluded.event_schedule_hash
                """, (checkpoint.message_id, next_version, event_cursor, status, payload, event_schedule_hash))
                if delivered:
                    connection.execute("""
                        INSERT INTO delivered_messages
                            (message_id, checkpoint_version, delivered_step)
                        VALUES (?, ?, ?)
                    """, (checkpoint.message_id, next_version, checkpoint.last_step))
                    if outbox_values[0] is not None:
                        connection.execute("""
                            INSERT INTO delivery_outbox
                                (message_id, destination, protected_payload, idempotency_key, status)
                            VALUES (?, ?, ?, ?, 'pending')
                        """, (
                            checkpoint.message_id, outbox_destination,
                            protected_outbox_payload, outbox_idempotency_key,
                        ))
                connection.execute("COMMIT")
                return next_version
            except Exception:
                connection.execute("ROLLBACK")
                raise

    def load(self, message_id: str) -> StoredRecoveryState | None:
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("message_id must not be empty")
        with self._lock:
            row = self._connection.execute("""
                SELECT version, event_cursor, status, checkpoint_json, event_schedule_hash
                FROM relay_checkpoints WHERE message_id = ?
            """, (message_id,)).fetchone()
            if row is None:
                return None
            checkpoint = _decode(row[3])
            if checkpoint.message_id != message_id:
                raise CorruptCheckpointError("checkpoint message ID does not match its key")
            seen = frozenset(item[0] for item in self._connection.execute(
                "SELECT message_id FROM delivered_messages"
            ).fetchall())
            return StoredRecoveryState(
                checkpoint, row[0], row[1], seen, row[2] == "delivered", row[4]
            )


    def has_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> bool:
        """Return whether this exact producer sequence and digest were accepted before."""
        with self._lock:
            row = self._connection.execute(
                "SELECT schedule_digest FROM authenticated_schedule_history "
                "WHERE producer_id=? AND sequence=?", (producer_id, sequence)
            ).fetchone()
            return row is not None and row[0] == schedule_digest

    def validate_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> None:
        """Validate a schedule sequence without changing durable producer state."""
        if not isinstance(producer_id, str) or not producer_id.strip():
            raise ValueError("producer_id must not be empty")
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1:
            raise ValueError("sequence must be a positive integer")
        if (
            not isinstance(schedule_digest, str) or len(schedule_digest) != 64
            or any(char not in "0123456789abcdef" for char in schedule_digest)
        ):
            raise ValueError("schedule_digest must be a lowercase SHA-256 hex digest")
        with self._lock:
            accepted = self._connection.execute(
                "SELECT schedule_digest FROM authenticated_schedule_history "
                "WHERE producer_id=? AND sequence=?", (producer_id, sequence)
            ).fetchone()
            if accepted is not None:
                if accepted[0] != schedule_digest:
                    raise ValueError("producer sequence was reused for different event content")
                return
            highwater = self._connection.execute(
                "SELECT sequence FROM authenticated_schedule_sequences WHERE producer_id=?",
                (producer_id,),
            ).fetchone()
            if highwater is not None and sequence <= highwater[0]:
                raise ValueError("authenticated event schedule replay detected")

    def accept_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> None:
        """Persist monotonic producer sequence history; allow exact accepted retries."""
        if not isinstance(producer_id, str) or not producer_id.strip():
            raise ValueError("producer_id must not be empty")
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1:
            raise ValueError("sequence must be a positive integer")
        if (
            not isinstance(schedule_digest, str) or len(schedule_digest) != 64
            or any(char not in "0123456789abcdef" for char in schedule_digest)
        ):
            raise ValueError("schedule_digest must be a lowercase SHA-256 hex digest")
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                accepted = connection.execute(
                    "SELECT schedule_digest FROM authenticated_schedule_history "
                    "WHERE producer_id=? AND sequence=?", (producer_id, sequence)
                ).fetchone()
                if accepted is not None:
                    if accepted[0] != schedule_digest:
                        raise ValueError("producer sequence was reused for different event content")
                    connection.execute("COMMIT")
                    return
                highwater = connection.execute(
                    "SELECT sequence FROM authenticated_schedule_sequences WHERE producer_id=?",
                    (producer_id,),
                ).fetchone()
                if highwater is not None and sequence <= highwater[0]:
                    raise ValueError("authenticated event schedule replay detected")
                connection.execute(
                    "INSERT INTO authenticated_schedule_history "
                    "(producer_id, sequence, schedule_digest) VALUES (?, ?, ?)",
                    (producer_id, sequence, schedule_digest),
                )
                connection.execute("""
                    INSERT INTO authenticated_schedule_sequences
                        (producer_id, sequence, schedule_digest) VALUES (?, ?, ?)
                    ON CONFLICT(producer_id) DO UPDATE SET
                        sequence=excluded.sequence, schedule_digest=excluded.schedule_digest
                """, (producer_id, sequence, schedule_digest))
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise

    def claim_outbox(
        self, worker_id: str, *, now: int, lease_seconds: int, limit: int = 10
    ) -> tuple[OutboxRecord, ...]:
        """Lease pending or expired records for at-least-once external delivery."""
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id must not be empty")
        for name, value in (("now", now), ("lease_seconds", lease_seconds), ("limit", limit)):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute("""
                    SELECT message_id, destination, protected_payload, idempotency_key, attempts
                    FROM delivery_outbox
                    WHERE status = 'pending' OR (status = 'inflight' AND lease_until <= ?)
                    ORDER BY message_id LIMIT ?
                """, (now, limit)).fetchall()
                records = []
                for row in rows:
                    attempts = row[4] + 1
                    lease_until = now + lease_seconds
                    connection.execute("""
                        UPDATE delivery_outbox
                        SET status='inflight', attempts=?, lease_owner=?, lease_until=?
                        WHERE message_id=?
                    """, (attempts, worker_id, lease_until, row[0]))
                    records.append(OutboxRecord(
                        row[0], row[1], bytes(row[2]), row[3], attempts, worker_id, lease_until
                    ))
                connection.execute("COMMIT")
                return tuple(records)
            except Exception:
                connection.execute("ROLLBACK")
                raise

    def acknowledge_outbox(self, message_id: str, worker_id: str) -> None:
        """Mark a handoff complete only for the worker holding the active lease."""
        with self._lock:
            cursor = self._connection.execute("""
                UPDATE delivery_outbox
                SET status='delivered', protected_payload=X'', lease_owner=NULL, lease_until=NULL
                WHERE message_id=? AND status='inflight' AND lease_owner=?
            """, (message_id, worker_id))
            if cursor.rowcount != 1:
                raise CheckpointConflictError("outbox lease is missing, expired, or owned by another worker")

    def release_outbox(self, message_id: str, worker_id: str, error: str) -> None:
        """Return a failed delivery to pending; the stable idempotency key is retained."""
        if not isinstance(error, str):
            raise TypeError("error must be a string")
        with self._lock:
            cursor = self._connection.execute("""
                UPDATE delivery_outbox
                SET status='pending', lease_owner=NULL, lease_until=NULL, last_error=?
                WHERE message_id=? AND status='inflight' AND lease_owner=?
            """, (error[:500], message_id, worker_id))
            if cursor.rowcount != 1:
                raise CheckpointConflictError("outbox lease is missing or owned by another worker")

    def outbox_status(self, message_id: str) -> str | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT status FROM delivery_outbox WHERE message_id=?", (message_id,)
            ).fetchone()
            return row[0] if row else None

    def is_delivered(self, message_id: str) -> bool:
        with self._lock:
            return self._connection.execute(
                "SELECT 1 FROM delivered_messages WHERE message_id = ?", (message_id,)
            ).fetchone() is not None
