# Benchmark methodology

## Purpose

This benchmark provides a deterministic, repeatable way to compare OpenLink's adaptive shortest-latency route calculation with a fixed-route baseline under controlled synthetic failures. It is a software experiment harness, not a live-network test.

## Generated topology

For a configuration with N nodes, the generator creates:

- N named nodes assigned deterministically across three synthetic domains.
- A ring backbone, ensuring the initial graph is connected.
- A configured number of additional non-ring links selected using the configured seed.
- Positive integer latency and bandwidth attributes generated from the same seeded pseudo-random generator.

The ring is a topology-generation convenience, not a claim that real federated networks have ring structure.

## Generated topology families

The generator supports three connected synthetic graph families:

- **Ring:** a cycle backbone with optional seeded non-ring links. This remains the default for backward compatibility.
- **Hub-and-spoke:** one central node connected to every other node, with optional additional links among the spokes.
- **Random tree:** a seeded random recursive tree in which each new node attaches to one earlier node, with optional additional links.

All families use the same node/domain labels, positive synthetic link attributes, failure-scenario generator, routing logic, and benchmark metrics. The configured extra-link count is validated against the number of possible non-backbone edges for the selected family. Comparing families helps expose sensitivity to graph structure; it does not make these distributions representative of production networks.

Example:

```python
from openlink import BenchmarkConfig, run_benchmark_sweep

configs = tuple(
    BenchmarkConfig(
        node_count=12,
        extra_link_count=4,
        scenario_count=50,
        failures_per_scenario=2,
        topology_family=family,
    )
    for family in ("ring", "hub_spoke", "random_tree")
)
report = run_benchmark_sweep(configs, seeds=(101, 202, 303, 404, 505))
```

## Fault injection

Each scenario samples a configured number of distinct events from the generated links and non-endpoint nodes. Source and destination nodes are excluded from node-failure sampling so the benchmark can measure path resilience rather than trivially failing the endpoints. A scenario may combine link and node failures. The source topology is not mutated by experiment execution.

## Strategies

- **Fixed-route baseline:** shortest-latency route computed before any failures; delivery succeeds only if every hop remains available.
- **Adaptive strategy:** shortest-latency route recomputed against the post-failure topology.

Both strategies use the same topology, link metrics, and failure scenario. This isolates the effect of route recomputation within this simulator. It does not compare against Babel, OSPF, BGP, DTN, or any production routing implementation.

## Metrics

- **Delivery ratio:** delivered attempts divided by total scenarios, reported independently for each strategy.
- **Recovered deliveries:** scenarios where the fixed route is broken but adaptive routing still delivers.
- **Route changes:** successful adaptive deliveries whose selected route differs from the pre-failure baseline route.
- **Recovery steps:** currently a deterministic count of one route recomputation for recovered scenarios. It is not elapsed time, convergence duration, packet loss duration, or a measured latency.
- **Per-scenario record:** failed links/nodes, delivery outcomes, selected routes, and recovery-step count.

JSON and CSV serializers expose the scenario-level records for independent analysis. The benchmark API returns text; it does not write files or access external systems.

## Repeated-seed evaluation sweeps

`run_benchmark_sweep` runs each supplied network/failure configuration over the same explicit set of unique seeds. This supports controlled experiments that vary network size, extra-link density, scenario count, or failures per scenario while retaining a repeatable trial set. The sweep report preserves seed-level delivery ratios, recovered-delivery counts, and route-change counts alongside per-configuration means and sample standard deviations.

The standard deviation describes variation between the selected seeded runs. It is not a confidence interval, does not correct for dependence between scenarios within one run, and does not establish statistical significance. Compare configurations using the same seed set and scenario count where possible. Keep raw seed-level outputs with any published aggregate.

Example:

```python
from openlink import BenchmarkConfig, run_benchmark_sweep, benchmark_sweep_to_json

configs = (
    BenchmarkConfig(node_count=8, extra_link_count=3, scenario_count=50,
                    failures_per_scenario=1),
    BenchmarkConfig(node_count=12, extra_link_count=6, scenario_count=50,
                    failures_per_scenario=2),
    BenchmarkConfig(node_count=16, extra_link_count=10, scenario_count=50,
                    failures_per_scenario=3),
)
report = run_benchmark_sweep(configs, seeds=(101, 202, 303, 404, 505))
print(benchmark_sweep_to_json(report))
```

## Reproducibility

A fixed BenchmarkConfig produces the same generated topology, failure scenarios, result sequence, and serialized output under the same supported Python behavior. Record the complete configuration and seed alongside any reported result. Do not compare results produced with different configurations as if they were controlled trials.

## Limitations and next research gates

- Synthetic graph distributions may not represent real Internet, mesh, cellular, or institutional networks.
- Link latency and bandwidth are configured attributes, not measured values.
- The simulator currently models a single message-delivery decision per scenario; it does not model queues, congestion, packet-level behavior, retransmission timers, or traffic load.
- Node failure is modeled by disabling incident links; there is no process, power, or physical-device model.
- The adaptive strategy is the same deterministic shortest-latency algorithm already in OpenLink, not a new routing protocol.
- No confidence intervals, hypothesis tests, live-device experiments, security claims, or field validation are provided by this milestone. Repeated-seed standard deviations are descriptive only.

Future research should add workload/traffic models, multiple routing strategies, repeated trials across topology families, confidence intervals, and a separately reviewed real-network validation plan before making operational performance claims.


## Packet-level resilience benchmark sweeps

The packet benchmark API exercises the time-varying engine with concurrent messages, MTU-bounded packetization, bounded queues, outages, bandwidth reductions/restoration, and deterministic packet-loss bursts. Each trial constructs one topology and uses the exact same generated messages, event schedule, packet settings, and seed for both strategies.

Use `PacketBenchmarkConfig`, `run_packet_benchmark_sweep`, and `packet_benchmark_to_json`:

```python
from openlink import (
    PacketBenchmarkConfig,
    packet_benchmark_to_json,
    run_packet_benchmark_sweep,
)

configs = tuple(
    PacketBenchmarkConfig(
        node_count=size,
        extra_link_count=links,
        topology_family=family,
        message_count=12,
        payload_bytes=1800,
        event_link_count=3,
        mtu_bytes=600,
        max_steps=100,
    )
    for family, size, links in (
        ("ring", 12, 6),
        ("hub_spoke", 24, 8),
        ("random_tree", 36, 12),
    )
)
report = run_packet_benchmark_sweep(
    configs,
    seeds=(101, 202, 303, 404, 505),
)
print(packet_benchmark_to_json(report))
```

The report retains each seed-level result and aggregates adaptive/fixed delivery rates, sample standard deviations, retransmission bytes, peak queue depth, and messages delivered only by the adaptive strategy. The same explicit seed set is used for every configuration. The JSON output is suitable for independent analysis and archival.

Generated events apply a deterministic outage, degraded bandwidth, restoration at reduced bandwidth, then a short packet-loss burst and loss reset on each selected link. This is a controlled stress profile, not a statistical model of any measured access network. The fixed strategy follows the initially selected route; adaptive routing recomputes the next hop using current simulated link state. The benchmark therefore measures this simulator's route-selection policy under the generated conditions, not a comparison with a deployed routing protocol.

Repeated-seed standard deviations are descriptive. They are not confidence intervals or significance tests. Do not infer real-network performance from these results. Preserve the raw JSON, configurations, and seeds when reporting results.
