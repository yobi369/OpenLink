# OpenLink

**Autonomous Federated Network Resilience — research-grade networking software**

OpenLink investigates how independently administered networks can cooperate to deliver authenticated messages across changing, intermittent, and failure-prone connectivity.

The project is a software research engine, not a consumer VPN, an ISP, or a claim to provide free global internet. It aims to make shared and alternative connectivity more resilient and measurable.

## Research question

Can a federated communication engine preserve authenticated message delivery across independently operated network domains when links and nodes fail, connectivity is intermittent, and security policies evolve?

## Current research scope

The implementation focuses on reproducible, deterministic network simulation:

1. Model nodes, administrative domains, and link state.
2. Register independently administered domains and explicit bilateral peering agreements.
3. Enforce domain admission, peering approval, and message-size policy during route selection.
4. Select deterministic minimum-latency paths that satisfy configured federation policies.
5. Relay message envelopes across multiple approved domains with per-hop audit traces.
6. Apply message expiry, duplicate suppression, and simulated delivery receipts.
7. Model bounded FIFO queues, store-and-forward traffic, MTU-bounded fragmentation, and reassembly.
8. Inject scheduled link degradation, outages, recovery, bandwidth changes, and packet loss.
9. Compare adaptive routing and fixed-route baselines under identical seeded workloads and event schedules.
10. Simulate federation peering withdrawal, domain outages, resumable relay checkpoints, and policy-checked recovery.
11. Persist payload-free recovery checkpoints and local deduplication receipts in SQLite, with transactional version checks.
12. Resume durable recovery from an automatically managed event cursor bound to a SHA-256 digest of the complete immutable event schedule.
13. Authenticate event schedules with Ed25519 producer signatures, validity windows, producer resource scopes, and durable replay history.
14. Protect persisted outbox payloads with AES-256-GCM and bind ciphertext to message ID and destination.
15. Commit protected delivery payloads to a SQLite transactional outbox alongside the terminal checkpoint and local deduplication receipt.
16. Dispatch outbox records with leases and stable receiver idempotency keys; use WAL mode and FULL synchronous commits.
17. Exercise a deterministic Raft protocol model under majority/minority partitions, leader replacement, and conflicting uncommitted log suffixes.
18. Provide a bounded JSON RPC framing primitive over mutually authenticated TLS, with certificate-bound peer identities and explicit peer allowlists.
19. Encode and validate Raft RequestVote and AppendEntries RPCs over the authenticated peer transport, binding candidate/leader IDs to the TLS-authenticated sender.
20. Run an experimental multi-process-per-node runtime with randomized elections, TLS listeners, heartbeats, and quorum-gated proposals.

The packet engine is a discrete-time research abstraction, not a complete wire-compatible IPv4/IPv6 stack. IP fragment headers, ICMP, TCP/QUIC congestion control, propagation delay, radio MAC scheduling, and operating-system packet handling are not implemented.

## Research principles

- **Evidence before claims:** simulation results are not real-world field validation.
- **Secure by design:** trust is explicit; a reachable node is not automatically trusted.
- **Standards before invention:** use established networking and cryptographic standards where appropriate.
- **Deterministic core:** routing and security enforcement must be explainable and testable. AI may assist analysis but must not override security policy.
- **Federation, not central ownership:** independent domains retain administrative control.
- **Cost realism:** software can improve sharing and efficiency; it cannot create bandwidth or eliminate infrastructure costs.

## Current status

**Stage:** deterministic topology and routing, seeded resilience experiments, three synthetic topology families, packet/failure simulation, repeated-seed benchmarks, policy-constrained federation, multi-domain message relay, resumable federation failure/recovery simulation, and SQLite-backed checkpoint persistence.

The federation layer models independently administered domains, bilateral peering approvals, enabled/disabled state, message-size limits, and policy-constrained route selection. The relay layer forwards a message envelope across the selected route, records payload-free hop and boundary decisions, rejects expired or previously delivered message IDs, and returns an in-memory delivery receipt.

**Important security limitation:** Ed25519 authenticates signed event schedules against explicitly configured trusted public keys, and a separate configured scope map restricts event targets. This is not yet a signed federation-agreement lifecycle or full operator identity system. The relay itself does not yet implement mutual peer authentication or end-to-end message encryption. AES-256-GCM is available for outbox payloads, but key provisioning and rotation remain external responsibilities.

The recovery engine models scheduled peering withdrawal, domain/link outages, alternative policy-approved routes, and resumable hop checkpoints. The durable coordinator accepts a complete event schedule, validates its digest and cursor, and can require an Ed25519 signature plus a persistent producer sequence to prevent forged or replayed schedules. SQLite uses WAL and FULL synchronous commits. A protected payload can be placed in a transactional outbox with the final checkpoint and receipt; the dispatcher retries with a stable idempotency key, requiring the receiver to deduplicate atomically. SQLite checkpoints and producer sequence state can be committed through either the deterministic in-memory `RaftCluster` model or the experimental `NetworkedReplicatedCheckpointStore`. The networked store sends checkpoint and producer-sequence commands through `RaftNodeRuntime`, then applies each node's committed log prefix to its own SQLite checkpoint database. Tests cover checkpoint updates, producer sequence state, outbox insertion, restart replay, and checkpoint commits after leader failover across three TLS-connected nodes. A separate process-isolated test runs one `NetworkedCheckpointReplica` per OS process through raw TCP fault proxies. It partitions the leader, verifies majority commits, heals the links, and checks checkpoint catch-up and restart. All nodes still run on one host; independent-host validation remains outstanding. Outbox leases/acknowledgements are local to the active leader; failover can redeliver, and the remote receiver must deduplicate by idempotency key. This remains at-least-once handoff, not exactly-once external effects. Abrupt process-exit tests do not prove physical power-loss behavior. Outbox leases/acknowledgements are local to the active leader; failover can redeliver, and the remote receiver must deduplicate by idempotency key. This remains at-least-once handoff, not exactly-once external effects. Abrupt process-exit tests do not prove physical power-loss behavior.

A mutually authenticated TLS peer transport validates certificate chains, hostname identity, OpenLink URI peer identity, allowlists, request correlation, and bounded JSON frames. Typed RequestVote and AppendEntries adapters bind claimed candidate/leader IDs to the authenticated certificate identity. The experimental `RaftNodeRuntime` adds one-node-per-process operation, randomized elections, heartbeats, quorum-gated proposals, SQLite restart/catch-up, per-follower `nextIndex`, and conflict-index backtracking. Three-node process tests and a controlled leader-isolation/recovery test run on one host. This is not yet independent-host validation, production membership management, snapshot transfer, or a production consensus service. See `docs/MULTI_HOST_RAFT_VALIDATION.md` and the operator-driven `docs/THREE_HOST_OPERATIONS_HARNESS.md`, which documents per-host mTLS configuration, the experimental `scripts/run_raft_node.py` control loop, independent-host fault campaigns, and evidence capture. See also `docs/AUTHENTICATED_PEER_TRANSPORT.md` and `docs/MULTIPROCESS_RAFT_RUNTIME.md`.

The packet and benchmark engines use synthetic discrete-time experiments. No live-device discovery, radio transmission, deployed Internet gateway, production federation identity lifecycle, or global connectivity is implemented. Simulation does not prove real-world performance.

## Development

The implementation targets Python 3.11 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md), [docs/FEDERATION_RECOVERY.md](docs/FEDERATION_RECOVERY.md), [docs/DURABLE_CHECKPOINTS.md](docs/DURABLE_CHECKPOINTS.md), and [docs/DURABLE_EVENT_CURSOR.md](docs/DURABLE_EVENT_CURSOR.md), [docs/REPLICATION_RESEARCH.md](docs/REPLICATION_RESEARCH.md), [docs/MULTI_HOST_RAFT_VALIDATION.md](docs/MULTI_HOST_RAFT_VALIDATION.md), and [docs/POWER_LOSS_VALIDATION.md](docs/POWER_LOSS_VALIDATION.md), for development workflow and research methodology.

## Responsible-use boundary

The simulator is intended for controlled research. OpenLink does not scan, access, or reconfigure networks unless a future, separately reviewed feature is explicitly designed and authorized to do so.

## License

License selection is pending. Until a license is added, standard copyright applies; do not assume the repository is open-source licensed.


An experimental `RaftNodeRuntime` now runs a node over its own TCP/TLS listener, campaigns using randomized election deadlines, sends periodic heartbeats, and commits proposals after majority acknowledgements. The integration suite now tests three distinct TLS/SQLite nodes both as independent runtime instances and as separate OS processes. It verifies leader election, quorum replication, leader termination, replacement election, and restart/catch-up. A separate injected-partition test proves a disconnected former leader cannot commit, the remaining majority can elect and commit, and the stale node catches up after healing. These tests still run on one host; cross-host partition campaigns, replication pipelining, conflict-term acceleration, dynamic membership, snapshots/log compaction, networked checkpoint-state-machine integration, and production readiness remain unproven. See `docs/MULTIPROCESS_RAFT_RUNTIME.md`.
