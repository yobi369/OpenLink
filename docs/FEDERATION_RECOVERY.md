# Federation failure and recovery simulation

## Scope
The recovery engine advances one relay hop per discrete simulation step. A scheduled
event can withdraw/restore bilateral peering, disable/enable a federation domain,
or take a link down/up. Events are applied before forwarding at their step.

## Checkpoint semantics
`RecoveryCheckpoint` retains the current node, completed node sequence, payload-free
hop trace, retry and route-change counters, failure origin step, and the simulated
domain/agreement/link-state snapshot. A run can be paused with `max_step` and resumed
by passing its checkpoint to `run_federation_recovery`. The checkpoint is the
authoritative simulated state on resume.

Completed hops are not replayed. A new route is selected from the last successfully
reached node under the current policy snapshot. Only bilateral-approved boundaries
and enabled domains are eligible. A domain outage at the node currently holding the
message pauses forwarding there until that domain recovers; the simulator does not
teleport the message out of an unavailable domain.

Checkpoints are immutable in-memory values. They demonstrate restartable simulation
state handoff between function calls, not durable disk/database persistence, process
crash consistency, or distributed consensus.

## Metrics
Each result reports:
- `delivery_rate`: 1.0 for delivered, otherwise 0.0 for the single-message trial
- `recovery_time_steps`: delivery step minus the first scheduled/observed failure step
- `retry_count`: simulation steps in which no permitted forwarding action was possible
- `route_changes`: changes to the remaining planned route after a checkpoint
- `duplicate_suppressions`: whether this message ID was already in the supplied
  delivered-ID set (0 or 1)

A successful delivery adds its message ID to the returned immutable deduplication set.
Use `summarize_federation_recovery` to aggregate delivery rate, mean recovery time
for delivered trials that experienced a failure, total retries, route changes, and
duplicate suppressions across a non-empty tuple of independent results. This is
experiment-local state, not a persistent or cryptographically protected exactly-once
guarantee.

## Reproducibility and limits
Failure schedules are explicit, ordered tuples; identical topology, policy, message,
event schedule, and checkpoint inputs produce deterministic results. The model
represents administrative policy and discrete forwarding hops, not authenticated
operators, real transports, packet-level serialization, or production failover.
