# OpenLink

**Autonomous Federated Network Resilience — research-grade networking software**

OpenLink investigates how independently administered networks can cooperate to deliver authenticated messages across changing, intermittent, and failure-prone connectivity.

The project is a software research engine, not a consumer VPN, an ISP, or a claim to provide free global internet. It aims to make shared and alternative connectivity more resilient and measurable.

## Research question

Can a federated communication engine preserve authenticated message delivery across independently operated network domains when links and nodes fail, connectivity is intermittent, and security policies evolve?

## Initial research scope

The implementation focuses on a reproducible, deterministic network simulator:

1. Model nodes, links, network domains, and link state.
2. Compute routes using explicit, inspectable link metrics.
3. Deliver messages over available paths.
4. Detect path failure and recompute a route.
5. Model bounded FIFO queues, store-and-forward relaying, shared per-tick link budgets, retries, and expiry.
6. Compare adaptive routing and fixed-route baselines across seeded synthetic topologies.
7. Test failure and traffic scenarios without touching real networks.

Future research may investigate fragmentation, alternative queue schedulers, federated gateways, authenticated relays, cryptographic agility, and AI-assisted anomaly detection. These are roadmap items, not current capabilities.

## Research principles

- **Evidence before claims:** simulation results are not real-world field validation.
- **Secure by design:** trust is explicit; a reachable node is not automatically trusted.
- **Standards before invention:** use established networking and cryptographic standards where appropriate.
- **Deterministic core:** routing and security enforcement must be explainable and testable. AI may assist analysis but must not override security policy.
- **Federation, not central ownership:** independent domains retain administrative control.
- **Cost realism:** software can improve sharing and efficiency; it cannot create bandwidth or eliminate infrastructure costs.

## Current status

**Stage:** Deterministic topology and routing simulator, failure experiments, repeated-seed benchmark sweeps, three synthetic topology families, and a first bounded traffic-workload model.

The benchmark engine generates connected synthetic ring, hub-and-spoke, and random-tree topologies, injects reproducible link/node failures, and compares adaptive shortest-latency routing with a fixed-route baseline. The traffic engine accepts ordered message workloads, enforces per-node FIFO queue capacity, applies shared per-tick link byte budgets, retries blocked messages, and expires messages at a configured simulation horizon. Transfers are atomic; fragmentation and packet-level protocol behaviour are not modelled. Simulation steps are not wall-clock network measurements. No live-device discovery, radio transmission, internet gateway, production cryptography, or global connectivity is implemented.

## Planned development gates

1. Research specification, prior-art review, and threat model.
2. Deterministic topology, routing, and bounded traffic simulation.
3. Comparative workload and queue-scheduler experiments.
4. Federated-domain trust and secure relay design.
5. Cryptographic agility prototype using reviewed libraries and standards.
6. Comparative benchmarks, security evaluation, and field-validation plan.

## Development

The initial implementation targets Python 3.11 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and [docs/](docs/) for the research specification.

## Responsible-use boundary

The simulator is intended for controlled research. OpenLink does not scan, access, or reconfigure networks unless a future, separately reviewed feature is explicitly designed and authorized to do so.

## License

License selection is pending. Until a license is added, standard copyright applies; do not assume the repository is open-source licensed.
