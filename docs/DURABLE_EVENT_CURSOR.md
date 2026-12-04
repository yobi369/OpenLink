# Durable event-cursor recovery

## Cursor integrity

`run_durable_federation_recovery` accepts the complete, ordered event schedule
on every invocation. A canonical SHA-256 digest binds the schedule to the
checkpoint; the next-unapplied event index is persisted with checkpoint progress.
Same-step events are consumed as a group. Altered schedules and inconsistent
cursors are rejected.

## Producer authentication and replay protection

`SignedEventSchedule` signs the canonical schedule envelope using Ed25519.
The envelope includes producer ID, monotonically increasing sequence, issue
time, expiry, and ordered events. The verifier checks an explicitly configured
trusted public key, signature, and validity window. The SQLite store remembers
the highest accepted sequence per producer. Repeating the exact same sequence
and digest is allowed for crash recovery; an older sequence or same-sequence
different content is rejected.

This authenticates the origin of the schedule relative to the configured key.
It does not prove that the producer is authorized to modify a particular domain.
Key distribution, rotation, revocation, hardware protection, signed peering
agreements, and operator authorization remain separate controls. The sequence
store is local to one SQLite database and therefore is not globally replay-safe
across independent replicas.

## Validation and limitations

Tests cover signature tampering, unknown producers, validity windows, monotonic
sequence checks, cursor tampering, same-step events, restart equivalence, and
concurrent checkpoint commits. SHA-256 schedule identity is not a signature.
