"""Seeded topology generation and reproducible resilience benchmarks."""

from __future__ import annotations

import csv
import io
import json
import random
from dataclasses import asdict, dataclass, replace
from statistics import mean, stdev

from .experiments import ExperimentResult, ExperimentSummary, FailureScenario, run_experiments
from .models import Link, Message, Node
from .topology import NetworkTopology


@dataclass(frozen=True, slots=True)
class BenchmarkConfig:
    """Complete input contract for a deterministic synthetic benchmark."""

    node_count: int = 12
    extra_link_count: int = 6
    scenario_count: int = 40
    failures_per_scenario: int = 2
    seed: int = 20261202
    topology_family: str = "ring"

    def __post_init__(self) -> None:
        if self.node_count < 3:
            raise ValueError("node_count must be at least 3")
        if self.extra_link_count < 0:
            raise ValueError("extra_link_count must not be negative")
        if self.topology_family not in {"ring", "hub_spoke", "random_tree"}:
            raise ValueError(
                "topology_family must be 'ring', 'hub_spoke', or 'random_tree'"
            )
        base_edge_count = (
            self.node_count if self.topology_family == "ring"
            else self.node_count - 1
        )
        maximum_extra = (
            self.node_count * (self.node_count - 1) // 2
        ) - base_edge_count
        if self.extra_link_count > maximum_extra:
            raise ValueError(
                "extra_link_count exceeds the number of available non-backbone links"
            )
        if self.scenario_count < 1:
            raise ValueError("scenario_count must be at least 1")
        if self.failures_per_scenario < 0:
            raise ValueError("failures_per_scenario must not be negative")
        available_events = base_edge_count + self.extra_link_count + self.node_count - 2
        if self.failures_per_scenario > available_events:
            raise ValueError("failures_per_scenario exceeds available failure events")


@dataclass(frozen=True, slots=True)
class BenchmarkReport:
    """Raw scenario outcomes and aggregate metrics for one seeded benchmark."""

    config: BenchmarkConfig
    results: tuple[ExperimentResult, ...]
    summary: ExperimentSummary
    route_changes: int


@dataclass(frozen=True, slots=True)
class BenchmarkSweepPoint:
    """Repeated-seed results for one fixed network/failure configuration."""

    config: BenchmarkConfig
    runs: tuple[BenchmarkReport, ...]
    mean_adaptive_delivery_ratio: float
    stdev_adaptive_delivery_ratio: float
    mean_baseline_delivery_ratio: float
    stdev_baseline_delivery_ratio: float
    mean_recovered_deliveries: float
    mean_route_changes: float


@dataclass(frozen=True, slots=True)
class BenchmarkSweepReport:
    """A reproducible matrix of benchmark configurations and random seeds."""

    seeds: tuple[int, ...]
    points: tuple[BenchmarkSweepPoint, ...]


def generate_topology(config: BenchmarkConfig) -> NetworkTopology:
    """Create a seeded connected topology from the selected graph family."""
    rng = random.Random(config.seed)
    topology = NetworkTopology()
    node_ids = tuple(f"node-{index:03d}" for index in range(config.node_count))
    for index, node_id in enumerate(node_ids):
        topology.add_node(Node(node_id, f"domain-{index % 3}"))

    if config.topology_family == "ring":
        backbone = {
            frozenset((node_ids[index], node_ids[(index + 1) % config.node_count]))
            for index in range(config.node_count)
        }
    elif config.topology_family == "hub_spoke":
        hub = node_ids[0]
        backbone = {
            frozenset((hub, node_id)) for node_id in node_ids[1:]
        }
    else:
        # A seeded random recursive tree: every new node attaches to one
        # earlier node, guaranteeing connectivity with n-1 backbone edges.
        backbone = set()
        for index in range(1, config.node_count):
            parent = rng.choice(node_ids[:index])
            backbone.add(frozenset((node_ids[index], parent)))

    candidates = [
        (node_ids[left], node_ids[right])
        for left in range(config.node_count)
        for right in range(left + 1, config.node_count)
        if frozenset((node_ids[left], node_ids[right])) not in backbone
    ]
    selected = rng.sample(candidates, config.extra_link_count)
    edges = sorted(
        [tuple(sorted(edge)) for edge in backbone] + selected
    )
    for left, right in edges:
        topology.add_link(
            Link(
                left,
                right,
                latency_ms=rng.randint(2, 40),
                bandwidth_mbps=rng.randint(20, 1000),
            )
        )
    return topology


def generate_scenarios(
    topology: NetworkTopology, config: BenchmarkConfig
) -> tuple[FailureScenario, ...]:
    """Generate repeatable, non-duplicated failure events for each scenario."""
    rng = random.Random(config.seed ^ 0x5EED5EED)
    link_events = [("link", link.left, link.right) for link in topology.links]
    source = "node-000"
    destination = f"node-{config.node_count - 1:03d}"
    node_events = [
        ("node", node.node_id, "") for node in topology.nodes
        if node.node_id not in (source, destination)
    ]
    events = link_events + node_events
    if config.failures_per_scenario > len(events):
        raise ValueError("not enough eligible failure events")
    scenarios = []
    for _ in range(config.scenario_count):
        selected = rng.sample(events, config.failures_per_scenario)
        failed_links = tuple(sorted(
            (left, right) for kind, left, right in selected if kind == "link"
        ))
        failed_nodes = tuple(sorted(
            left for kind, left, _ in selected if kind == "node"
        ))
        scenarios.append(FailureScenario(failed_links, failed_nodes))
    return tuple(scenarios)


def run_benchmark(config: BenchmarkConfig = BenchmarkConfig()) -> BenchmarkReport:
    """Run a full seeded benchmark against the fixed-route baseline."""
    topology = generate_topology(config)
    message = Message(
        message_id=f"benchmark-seed-{config.seed}",
        source="node-000",
        destination=f"node-{config.node_count - 1:03d}",
        payload=b"openlink-benchmark",
    )
    scenarios = generate_scenarios(topology, config)
    results, summary = run_experiments(topology, message, scenarios)
    route_changes = sum(
        result.adaptive_delivery.delivered
        and result.adaptive_delivery.route is not None
        and result.adaptive_delivery.route.nodes != result.baseline_route
        for result in results
    )
    return BenchmarkReport(config, results, summary, route_changes)


def run_benchmark_sweep(
    configurations: tuple[BenchmarkConfig, ...],
    seeds: tuple[int, ...],
) -> BenchmarkSweepReport:
    """Run every configuration over every seed and summarize across trials.

    Each configuration is held constant while seeds vary. This supports
    controlled comparisons across network sizes and failure intensities.
    Standard deviations describe variation between seeded runs; they are not
    confidence intervals and do not imply real-network performance.
    """
    if not configurations:
        raise ValueError("at least one benchmark configuration is required")
    if not seeds:
        raise ValueError("at least one seed is required")
    if len(set(seeds)) != len(seeds):
        raise ValueError("seeds must be unique")

    points = []
    for config in configurations:
        runs = tuple(run_benchmark(replace(config, seed=seed)) for seed in seeds)
        adaptive = tuple(run.summary.adaptive_delivery_ratio for run in runs)
        baseline = tuple(run.summary.baseline_delivery_ratio for run in runs)
        points.append(BenchmarkSweepPoint(
            config=config,
            runs=runs,
            mean_adaptive_delivery_ratio=mean(adaptive),
            stdev_adaptive_delivery_ratio=stdev(adaptive) if len(adaptive) > 1 else 0.0,
            mean_baseline_delivery_ratio=mean(baseline),
            stdev_baseline_delivery_ratio=stdev(baseline) if len(baseline) > 1 else 0.0,
            mean_recovered_deliveries=mean(
                run.summary.recovered_deliveries for run in runs
            ),
            mean_route_changes=mean(run.route_changes for run in runs),
        ))
    return BenchmarkSweepReport(tuple(seeds), tuple(points))


def benchmark_sweep_to_json(report: BenchmarkSweepReport) -> str:
    """Serialize all sweep configurations, seeds, and aggregate metrics."""
    payload = {
        "seeds": list(report.seeds),
        "points": [
            {
                "configuration": asdict(point.config),
                "aggregate": {
                    "mean_adaptive_delivery_ratio": point.mean_adaptive_delivery_ratio,
                    "stdev_adaptive_delivery_ratio": point.stdev_adaptive_delivery_ratio,
                    "mean_baseline_delivery_ratio": point.mean_baseline_delivery_ratio,
                    "stdev_baseline_delivery_ratio": point.stdev_baseline_delivery_ratio,
                    "mean_recovered_deliveries": point.mean_recovered_deliveries,
                    "mean_route_changes": point.mean_route_changes,
                },
                "runs": [
                    {
                        "seed": run.config.seed,
                        "adaptive_delivery_ratio": run.summary.adaptive_delivery_ratio,
                        "baseline_delivery_ratio": run.summary.baseline_delivery_ratio,
                        "recovered_deliveries": run.summary.recovered_deliveries,
                        "route_changes": run.route_changes,
                    }
                    for run in point.runs
                ],
            }
            for point in report.points
        ],
    }
    return json.dumps(payload, indent=2, sort_keys=True)


def benchmark_to_json(report: BenchmarkReport) -> str:
    """Serialize a benchmark report as stable, machine-readable JSON."""
    scenarios = []
    for index, result in enumerate(report.results):
        scenarios.append({
            "scenario_index": index,
            "failed_links": [list(edge) for edge in result.scenario.failed_links],
            "failed_nodes": list(result.scenario.failed_nodes),
            "baseline_delivered": result.baseline_delivered,
            "adaptive_delivered": result.adaptive_delivery.delivered,
            "baseline_route": list(result.baseline_route) if result.baseline_route else None,
            "adaptive_route": (
                list(result.adaptive_delivery.route.nodes)
                if result.adaptive_delivery.route else None
            ),
            "recovery_steps": result.recovery_steps,
        })
    payload = {
        "config": asdict(report.config),
        "summary": asdict(report.summary),
        "route_changes": report.route_changes,
        "scenarios": scenarios,
    }
    return json.dumps(payload, indent=2, sort_keys=True)


def benchmark_to_csv(report: BenchmarkReport) -> str:
    """Serialize per-scenario benchmark outcomes as CSV."""
    output = io.StringIO(newline="")
    fields = (
        "scenario_index", "failed_links", "failed_nodes", "baseline_delivered",
        "adaptive_delivered", "baseline_route", "adaptive_route", "recovery_steps",
    )
    writer = csv.DictWriter(output, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    for index, result in enumerate(report.results):
        writer.writerow({
            "scenario_index": index,
            "failed_links": json.dumps(result.scenario.failed_links),
            "failed_nodes": json.dumps(result.scenario.failed_nodes),
            "baseline_delivered": result.baseline_delivered,
            "adaptive_delivered": result.adaptive_delivery.delivered,
            "baseline_route": json.dumps(result.baseline_route),
            "adaptive_route": json.dumps(
                result.adaptive_delivery.route.nodes if result.adaptive_delivery.route else None
            ),
            "recovery_steps": result.recovery_steps,
        })
    return output.getvalue()
