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
4. Select deterministic minimum-latency paths that satisfy the configured federation policies.
5. Deliver messages over available paths.
6. Model bounded FIFO queues, store-and-forward relaying, shared per-tick link byte budgets, retries, and expiry.
7. Fragment payloads into MTU-bounded packets and reassemble complete messages at the destination.
8. Inject scheduled link degradation, outages, recovery, bandwidth changes, and packet loss.
9. Compare adaptive routing and fixed-route baselines under identical seeded workloads and event schedules.

The packet engine is a discrete-time research abstraction. It models MTU-bounded fragmentation and message reassembly, not a complete wire-compatible IPv4/IPv6 stack: IP identification/fragment-offset fields, ICMP, TCP/QUIC congestion control, propagation delay, radio MAC scheduling, and operating-system packet handling are not implemented.

## Research principles

- **Evidence before claims:** simulation results are not real-world field validation.
- **Secure by design:** trust is explicit; a reachable node is not automatically trusted.
- **Standards before invention:** use established networking and cryptographic standards where appropriate.
- **Deterministic core:** routing and security enforcement must be explainable and testable. AI may assist analysis but must not override security policy.
- **Federation, not central ownership:** independent domains retain administrative control.
- **Cost realism:** software can improve sharing and efficiency; it cannot create bandwidth or eliminate infrastructure costs.

## Current status

**Stage:** Deterministic topology and routing, seeded failure experiments, three synthetic topology families, bounded message traffic, an MTU-aware packet/failure simulation engine, repeated-seed packet resilience benchmarks, and a policy-constrained federation foundation.

The federation foundation models independent domain records, bilateral peering approvals, enabled/disabled domains, per-domain and per-agreement message-size limits, and deterministic route selection that excludes unapproved cross-domain links. A longer permitted path can be selected when the shortest path crosses a boundary without an active bilateral agreement. Decisions include a route or a denial reason and the domain boundaries crossed.

**Important security limitation:** federation approvals are simulated administrative policy inputs, not cryptographic proof of operator identity. This milestone does not implement peer authentication, signed agreements, encryption, integrity protection, replay protection, or production key management.

The packet engine supports payload fragmentation under a configured MTU, packet-level serialization and reassembly, scheduled link availability/bandwidth/loss changes, preserved partial serialization across outages, timeout-based retransmission, bounded packet queues, and fixed-versus-adaptive route comparison. Reports include packet delivery, queue depth by step, retransmission bytes, and simulated recovery steps. All counters are discrete simulation measurements, not wall-clock network measurements.

The benchmark suites use synthetic, discrete-time experiments: no live-device discovery, radio transmission, Internet gateway, production cryptography, or global connectivity is implemented. Simulation does not prove real-world performance.

## Development

The implementation targets Python 3.11 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/](docs/) for development workflow and research methodology.

## Responsible-use boundary

The simulator is intended for controlled research. OpenLink does not scan, access, or reconfigure networks unless a future, separately reviewed feature is explicitly designed and authorized to do so.

## License

License selection is pending. Until a license is added, standard copyright applies; do not assume the repository is open-source licensed.
