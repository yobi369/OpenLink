# OpenLink

**Autonomous Federated Network Resilience — research-grade networking software**

OpenLink investigates how independently administered networks can cooperate to deliver authenticated messages across changing, intermittent, and failure-prone connectivity.

The project is a software research engine, not a consumer VPN, an ISP, or a claim to provide free global internet. It aims to make shared and alternative connectivity more resilient and measurable.

## Research question

Can a federated communication engine preserve authenticated message delivery across independently operated network domains when links and nodes fail, connectivity is intermittent, and security policies evolve?

## Initial research scope

The first implementation focuses on a reproducible, deterministic network simulator and a small set of measurable behaviours:

1. Model nodes, links, network domains, and link state.
2. Compute routes using explicit, inspectable link metrics.
3. Deliver messages over available paths.
4. Detect path failure and recompute a route.
5. Record delivery, route changes, and recovery metrics.
6. Test adversarial and failure scenarios without touching real networks.

Later research may investigate store-and-forward delivery, federated gateways, authenticated relays, cryptographic agility, and AI-assisted anomaly detection. These are roadmap items, not current capabilities.

## Research principles

- **Evidence before claims:** simulation results are not real-world field validation.
- **Secure by design:** trust is explicit; a reachable node is not automatically trusted.
- **Standards before invention:** use established networking and cryptographic standards where appropriate.
- **Deterministic core:** routing and security enforcement must be explainable and testable. AI may assist analysis but must not override security policy.
- **Federation, not central ownership:** independent domains retain administrative control.
- **Cost realism:** software can improve sharing and efficiency; it cannot create bandwidth or eliminate infrastructure costs.

## Current status

**Stage:** Deterministic simulator, resilience experiments, repeated-seed evaluation sweeps, and three synthetic topology families.

OpenLink can generate connected synthetic ring, hub-and-spoke, and random-tree topologies with seeded additional links, inject reproducible link/node failures, and compare adaptive shortest-latency routing with an original fixed-route baseline. Benchmark reports include delivery ratios, recovered deliveries, route changes, and per-scenario outcomes, with JSON and CSV serialization. A repeated-seed sweep API evaluates multiple network/failure configurations across a shared seed set and reports per-configuration means and between-run sample standard deviations while preserving seed-level results. A recovery step is one deterministic route recomputation, not a wall-clock measurement. Results remain simulated; no live-device discovery, radio transmission, internet gateway, production cryptography, or global connectivity is implemented.

## Planned development gates

1. Research specification, prior-art review, and threat model.
2. Deterministic topology and routing simulator.
3. Message delivery, link failure, and recovery experiments.
4. Federated-domain trust and secure relay design.
5. Cryptographic agility prototype using reviewed libraries and standards.
6. Comparative benchmarks, security evaluation, and field-validation plan.

## Development

The initial implementation targets Python 3.11 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and [docs/](docs/) for the research specification.

## Responsible-use boundary

The simulator is intended for controlled research. OpenLink does not scan, access, or reconfigure networks unless a future, separately reviewed feature is explicitly designed and authorized to do so.

## License

License selection is pending. Until a license is added, standard copyright applies; do not assume the repository is open-source licensed.
