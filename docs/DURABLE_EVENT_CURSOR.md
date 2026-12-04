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
trusted public key, signature, and validity window. A separate producer scope
map must authorize every event target and peer resource. The SQLite store keeps
per-producer accepted sequence history and a high-water mark. Repeating an exact
previously accepted sequence/digest is allowed for crash recovery, even after a
newer schedule is accepted; an older never-before-accepted sequence or a reused
sequence with different content is rejected. An already accepted schedule can
be resumed after its admission expiry, but a new expired schedule cannot be admitted.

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
