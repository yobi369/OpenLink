# Durable event-cursor recovery

## Problem addressed

The low-level recovery simulator accepts a caller-provided tuple of events. The
SQLite store previously persisted an integer event cursor, but did not bind that
cursor to the event schedule or make the recovery engine consume it. Callers had
to slice the schedule manually, creating a risk of replaying or skipping events.

## Cursor-aware orchestration

`run_durable_federation_recovery` accepts the complete, ordered, immutable event
schedule on every invocation. It computes a canonical SHA-256 digest over every
event's step, type, target, and peer. The digest and next-unapplied event index
are stored atomically with the checkpoint.

On restart the coordinator:
1. Loads the checkpoint, version, event cursor, and schedule digest.
2. Rejects a changed schedule or a cursor inconsistent with checkpoint progress.
3. Passes only the unapplied suffix to the deterministic recovery engine.
4. Counts every event at or before the committed simulation step, including
   multiple events scheduled for the same step.
5. Atomically saves the new checkpoint, cursor, schedule digest, and—on delivery—
   the deduplication receipt.

The store migrates older SQLite databases by adding a nullable schedule-digest
column. Existing records without a digest are deliberately not resumed by the
new coordinator: their event history cannot be proven. They require an explicit
operator migration/replay decision rather than an unsafe guess.

## Validation

Tests cover stable schedule identity, same-step event batches, unprocessed future
events, altered schedules, legacy records, delivery terminality, and repeated
close/reopen cycles. A repeated-restart execution is compared against one
uninterrupted run for identical final checkpoint and delivery metrics.

## Limits

The digest binds the checkpoint to event content; it does not authenticate the
event producer or prove that an operator was authorized to schedule an event.
The digest is not a signature. SQLite remains single-host storage. This design
does not provide multi-host consensus, replicated durability, external side-effect
atomicity, or exactly-once delivery across independent systems.
