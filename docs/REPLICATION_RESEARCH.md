# Replicated event-log consensus research

## What is implemented

`RaftCluster` is a deterministic protocol model for a cluster of at least three
nodes. It models terms, one-vote-per-term, log freshness during elections,
AppendEntries consistency, majority commit, minority partition rejection,
leader replacement, and truncation of conflicting uncommitted suffixes. Each
node can now persist its own term, vote, log and commit index in an independent
SQLite database using WAL/FULL synchronization. A restarted cluster restores
node state and must elect a leader again.

The model is useful for repeatable safety experiments and regression tests. It
does not open sockets, authenticate node identities, persist Raft term/vote/log
state, or run across independently hosted machines. The cluster and its transport
are in-memory. It must not be described as a production distributed consensus
service or as multi-host durable replication.

## Safety properties tested

- A proposal is committed only after a majority acknowledges the log.
- A minority partition cannot commit new entries.
- A candidate with a stale log cannot win votes from nodes holding a more
  up-to-date log.
- A new majority leader overwrites conflicting uncommitted entries from an
  isolated former leader after connectivity is restored.
- Committed log prefixes are consistent across the reachable quorum.

## Production gap

A production deployment still requires an independently operated Raft service
or a separately reviewed networked implementation with persistent term, vote,
log, and commit metadata; authenticated transport; membership-change protocol;
snapshotting and compaction; election timeouts; backpressure; operational
observability; and failure testing across real hosts and network partitions.

The replicated checkpoint state machine is now wired to the Raft research model
and tested across three independent local Raft/checkpoint database pairs. The
remaining deployment gap is the in-memory transport: this is not a networked
multi-host service.
