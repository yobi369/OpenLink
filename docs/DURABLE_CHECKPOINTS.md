# Durable relay checkpoints

## Local durability profile

`SQLiteCheckpointStore` opens SQLite in WAL mode with `synchronous=FULL`,
foreign-key enforcement and a 10-second busy timeout. Checkpoint, cursor,
schedule identity, delivery receipt, and optional outbox insertion are committed
in a single `BEGIN IMMEDIATE` transaction. A stale optimistic version is rejected.

WAL plus FULL requests SQLite's strongest standard commit synchronization for
the database/WAL files. Actual guarantees still depend on the operating system,
filesystem, storage controller, virtualized block device, and hardware honoring
flush/barrier requests. It is not proof against every power-loss or media failure.

## Transactional delivery outbox

When the final checkpoint is committed, callers may supply a *protected*
(encrypted or otherwise application-protected) payload, destination, and stable
idempotency key. The outbox row is inserted in the same SQLite transaction as
the terminal checkpoint and local deduplication receipt.

Workers lease pending records. Expired leases can be reclaimed. Failed attempts
return to pending; successful handoff clears the stored protected payload.
The dispatcher sends the same idempotency key on every attempt.

This is an at-least-once handoff. A crash after the remote side effect but before
local acknowledgement can cause a retry. The remote receiver must atomically
deduplicate the idempotency key with its own side effect. Without receiver-side
idempotency or a shared distributed transaction, exactly-once external effects
cannot be guaranteed. The outbox does not encrypt payloads itself; callers can use the AES-256-GCM
helpers in `openlink.payload_crypto` to encrypt payloads and bind ciphertext to
the message ID and destination as authenticated associated data. Encryption keys
must be managed outside this store (preferably by a KMS or protected secret store).

## Crash validation

Tests verify WAL/FULL/fullfsync configuration, rollback of outbox insertion failures,
lease recovery, stable idempotency keys, and reopening after abrupt process
termination immediately after a committed transaction. Process termination is
not equivalent to physical power removal. A real deployment still requires
filesystem/device-specific power-cut testing, backups, restore drills, and
operational monitoring.

## Explicit limitations

Each `SQLiteCheckpointStore` remains local to one node. `ReplicatedCheckpointStore`
now commits checkpoint snapshots and producer sequence updates through the Raft
research log, then applies committed commands to reachable per-node SQLite stores.
The Raft transport is still in-memory, so this is a replicated-cluster simulation,
not a deployed multi-host high-availability service. Outbox lease/ack status is
local to the active leader; failover may cause redelivery, which must be deduplicated
by the receiver using the stable idempotency key. See `docs/REPLICATION_RESEARCH.md`.
