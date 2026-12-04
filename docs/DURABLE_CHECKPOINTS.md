# Durable relay checkpoints

## Scope and guarantees

`SQLiteCheckpointStore` adds local durable storage for the in-memory
`RecoveryCheckpoint`. It stores relay metadata only: current/completed nodes,
payload-free hop traces, retry and route-change counters, failure step, domain and
peering policy snapshot, link states, and a caller-supplied cursor for the next
unapplied failure event. Message payload bytes and cryptographic secrets are not
stored.

Each checkpoint save uses a SQLite transaction (`BEGIN IMMEDIATE`) and an
optimistic version check. Stale writers receive `CheckpointConflictError`.
When `delivered=True` is supplied, the final checkpoint and durable deduplication
receipt are committed in the same transaction. This avoids a crash-visible split
between those two local records.

A restart flow is: load by message ID, pass the recovered checkpoint to
`run_federation_recovery`, and supply only events not yet applied.
The event cursor is stored atomically alongside the checkpoint; the caller remains
responsible for retaining the immutable event schedule and advancing that cursor
consistently with the recovery step.

## Explicit limitations

SQLite provides local, single-host persistence. It is not a distributed durable
queue, replicated log, consensus protocol, multi-region store, or production
exactly-once delivery guarantee. A committed deduplication receipt prevents a
second local commit for the same ID, but cannot make an external side effect
atomic with the SQLite transaction. No payload, key material, or signed receipt
is persisted. Corrupt records are rejected rather than silently repaired.

Tests simulate process restart by closing and reopening the database, verify
completed-hop continuity, exercise optimistic concurrency with two connections,
and validate atomic checkpoint/receipt behavior. They do not constitute
power-loss testing on every filesystem or distributed crash-consistency evidence.
