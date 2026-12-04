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

**Important security limitation:** operator IDs and peering approvals are simulation policy inputs, not cryptographic proof of identity or consent. Delivery receipts are not signed. The relay does not implement peer authentication, signed agreements, encryption, integrity protection, or production key management.

The recovery engine models scheduled peering withdrawal, domain/link outages, alternative policy-approved routes, and resumable hop checkpoints. The durable recovery coordinator accepts the complete event schedule on every restart, binds it to a SHA-256 digest, validates the next-unapplied event cursor, and atomically persists cursor progress with checkpoint metadata and final deduplication receipts. It does not provide distributed consensus, replicated durability, or an exactly-once guarantee for external side effects. The synchronous relay API remains a stable-snapshot baseline.

The packet and benchmark engines use synthetic discrete-time experiments. No live-device discovery, radio transmission, Internet gateway, production cryptography, or global connectivity is implemented. Simulation does not prove real-world performance.

## Development

The implementation targets Python 3.11 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md), [docs/FEDERATION_RECOVERY.md](docs/FEDERATION_RECOVERY.md), [docs/DURABLE_CHECKPOINTS.md](docs/DURABLE_CHECKPOINTS.md), and [docs/DURABLE_EVENT_CURSOR.md](docs/DURABLE_EVENT_CURSOR.md) for development workflow and research methodology.

## Responsible-use boundary

The simulator is intended for controlled research. OpenLink does not scan, access, or reconfigure networks unless a future, separately reviewed feature is explicitly designed and authorized to do so.

## License

License selection is pending. Until a license is added, standard copyright applies; do not assume the repository is open-source licensed.
