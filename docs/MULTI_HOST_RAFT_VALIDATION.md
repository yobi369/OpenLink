# Multi-host Raft validation plan

## Current implementation boundary

OpenLink now includes a deterministic Raft protocol model and optional independent
SQLite persistence for each simulated node's term, vote, log, and commit index.
Tests restart a three-node cluster from three separate database files and exercise
quorum behavior under modeled partitions.

The transport remains in-memory. The model does not run nodes on separate hosts,
does not authenticate peer RPCs, and does not implement dynamic membership or
snapshot compaction. A `ReplicatedCheckpointStore` state machine now commits checkpoint snapshots
and producer sequence updates through the Raft log and applies them to each
reachable replica's independent SQLite checkpoint database. Outbox lease/ack
status remains local to the active leader and may cause safe duplicate handoff
attempts after failover. This is still not a production multi-host consensus service.

## Required deployment architecture

- Three or five independently hosted nodes; never colocate all quorum members on
  one failure domain for a production availability claim.
- One local durable volume and one Raft state database per node.
- Authenticated, encrypted node-to-node transport with explicit peer identities.
- A persistent membership configuration and controlled membership-change process.
- Election timers, heartbeat monitoring, retry/backoff, bounded replication queues,
  snapshot/compaction and log repair.
- A state-machine adapter that commits event-log entries before applying them to
  recovery/checkpoint state.
- An outbox commit tied to the replicated state-machine commit index.
- Monitoring for leader changes, quorum loss, replication lag, disk pressure,
  log growth, and failed snapshots.

## Required fault-injection experiment

1. Deploy three nodes in separate VMs/hosts with independent volumes.
2. Verify a leader is elected and commit a baseline event.
3. Isolate the leader from both followers; confirm it cannot commit.
4. Keep a two-node majority connected; confirm it elects a leader and commits.
5. Restart the isolated node with its original persistent volume.
6. Heal the partition and verify the stale node converges to the committed log.
7. Kill a follower during replication and verify the remaining quorum progresses.
8. Remove quorum entirely and verify writes stop rather than acknowledge uncommitted
   state.
9. Restart all nodes and verify the committed prefix and state-machine snapshot.
10. Repeat with network delay, packet loss, reordering, process termination and
    disk-full conditions.

## Acceptance criteria

- No two leaders can commit conflicting entries in the same term.
- No entry is acknowledged as committed without a majority.
- Committed entries survive process and host restart.
- Rejoining nodes converge to the same committed prefix.
- Minority partitions stop accepting writes.
- The recovery state machine applies each committed event exactly once locally.
- Outbox records become dispatchable only after their replicated commit is durable.

## Status

The in-memory protocol and separate SQLite node-persistence model are implemented
and tested. The independent-host transport, production identity, checkpoint
state-machine integration, and actual three-host fault-injection campaign remain
unimplemented. Do not claim production multi-host consensus until those gates pass.
