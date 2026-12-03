# OpenLink

**Autonomous Federated Network Resilience — research-grade networking software**

OpenLink investigates how independently administered networks can cooperate to deliver authenticated messages across changing, intermittent, and failure-prone connectivity.

The project is a software research engine, not a consumer VPN, an ISP, or a claim to provide free global internet. It aims to make shared and alternative connectivity more resilient and measurable.

## Research question

Can a federated communication engine preserve authenticated message delivery across independently operated network domains when links and nodes fail, connectivity is intermittent, and security policies evolve?

## Initial research scope

The implementation focuses on reproducible, deterministic network simulation:

1. Model nodes, links, network domains, and link state.
2. Compute routes using explicit, inspectable link metrics.
3. Deliver messages over available paths.
4. Detect path failure and recompute a route.
5. Model bounded FIFO queues, store-and-forward relaying, shared per-tick link byte budgets, retries, and expiry.
6. Fragment payloads into MTU-bounded packets and reassemble complete messages at the destination.
7. Inject scheduled link degradation, outages, recovery, bandwidth changes, and packet loss.
8. Preserve in-flight packet byte progress during link outages and retransmit lost packets after deterministic timeouts.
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

**Stage:** Deterministic topology and routing, seeded failure experiments, three synthetic topology families, bounded message traffic, an MTU-aware packet/failure simulation engine, and repeated-seed packet resilience benchmarks.

The packet engine supports payload fragmentation under a configured MTU, packet-level serialization and reassembly, scheduled link availability/bandwidth/loss changes, preserved partial serialization across outages, timeout-based retransmission, bounded packet queues, and fixed-versus-adaptive route comparison. Reports include packet delivery, queue depth by step, retransmission bytes, and simulated recovery steps. All counters are discrete simulation measurements, not wall-clock network measurements.

The packet benchmark suite runs concurrent message workloads across ring, hub-and-spoke, and random-tree topologies, with repeated seeds and identical adaptive/fixed-route inputs. It aggregates delivery rate, retransmission bytes, peak queue depth, and adaptive-only recovered messages while retaining raw per-seed outcomes. These are synthetic, discrete-time experiments: no live-device discovery, radio transmission, Internet gateway, production cryptography, or global connectivity is implemented. Simulation does not prove real-world performance.

## Development

The implementation targets Python 3.11 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/](docs/) for development workflow and research methodology.

## Responsible-use boundary

The simulator is intended for controlled research. OpenLink does not scan, access, or reconfigure networks unless a future, separately reviewed feature is explicitly designed and authorized to do so.

## License

License selection is pending. Until a license is added, standard copyright applies; do not assume the repository is open-source licensed.
