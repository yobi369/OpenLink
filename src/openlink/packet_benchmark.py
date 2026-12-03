"""Repeated-seed packet resilience benchmarks across synthetic topology families."""

from __future__ import annotations

import json
import random
from dataclasses import asdict, dataclass
from statistics import mean, stdev

from .benchmark import BenchmarkConfig, generate_topology
from .dynamic import LinkEvent, PacketConfig, PacketTrafficReport, run_strategy_comparison
from .models import Message


@dataclass(frozen=True, slots=True)
class PacketBenchmarkConfig:
    """Workload and topology settings for one packet-level benchmark point."""

    node_count: int = 12
    extra_link_count: int = 6
    topology_family: str = "ring"
    message_count: int = 8
    payload_bytes: int = 1200
    event_link_count: int = 2
    mtu_bytes: int = 600
    queue_capacity: int = 256
    max_steps: int = 100
    tick_duration_ms: int = 100

    def __post_init__(self) -> None:
        # Reuse topology validation so the two benchmark APIs share one contract.
        BenchmarkConfig(
            node_count=self.node_count,
            extra_link_count=self.extra_link_count,
            scenario_count=1,
            failures_per_scenario=0,
            topology_family=self.topology_family,
        )
        for name in ("message_count", "payload_bytes", "mtu_bytes",
                     "queue_capacity", "max_steps", "tick_duration_ms"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if isinstance(self.event_link_count, bool) or not isinstance(self.event_link_count, int):
            raise ValueError("event_link_count must be an integer")
        if self.event_link_count < 0:
            raise ValueError("event_link_count must not be negative")
        backbone_edges = self.node_count if self.topology_family == "ring" else self.node_count - 1
        if self.event_link_count > backbone_edges + self.extra_link_count:
            raise ValueError("event_link_count exceeds the topology link count")
        if self.max_steps < 8 + max(0, self.event_link_count - 1) * 5:
            raise ValueError("max_steps is too short for the scheduled event horizon")
        if self.mtu_bytes <= 20:
            raise ValueError("mtu_bytes must exceed the 20-byte modeled header")


@dataclass(frozen=True, slots=True)
class PacketBenchmarkRun:
    seed: int
    adaptive: PacketTrafficReport
    fixed: PacketTrafficReport
    adaptive_advantage: float
    recovered_messages: int


@dataclass(frozen=True, slots=True)
class PacketBenchmarkPoint:
    config: PacketBenchmarkConfig
    runs: tuple[PacketBenchmarkRun, ...]
    mean_adaptive_delivery_rate: float
    stdev_adaptive_delivery_rate: float
    mean_fixed_delivery_rate: float
    stdev_fixed_delivery_rate: float
    mean_adaptive_retransmission_bytes: float
    mean_fixed_retransmission_bytes: float
    mean_adaptive_peak_queue_depth: float
    mean_fixed_peak_queue_depth: float
    mean_recovered_messages: float


@dataclass(frozen=True, slots=True)
class PacketBenchmarkReport:
    seeds: tuple[int, ...]
    points: tuple[PacketBenchmarkPoint, ...]


def generate_packet_workload(
    config: PacketBenchmarkConfig, seed: int
) -> tuple[Message, ...]:
    """Create deterministic concurrent messages between fixed endpoints."""
    rng = random.Random(seed ^ 0x0BADC0DE)
    source = "node-000"
    destination = f"node-{config.node_count - 1:03d}"
    messages = []
    for index in range(config.message_count):
        size = max(1, config.payload_bytes + rng.randint(-config.payload_bytes // 5,
                                                         config.payload_bytes // 5))
        messages.append(Message(
            f"packet-bench-{seed}-{index:04d}",
            source,
            destination,
            bytes([65 + index % 26]) * size,
        ))
    return tuple(messages)


def generate_packet_events(
    topology, config: PacketBenchmarkConfig, seed: int
) -> tuple[LinkEvent, ...]:
    """Schedule reproducible outages, reduced bandwidth, and loss bursts."""
    if config.event_link_count == 0:
        return ()
    rng = random.Random(seed ^ 0x51A7E)
    links = sorted(topology.links, key=lambda link: (link.left, link.right))
    selected = rng.sample(links, config.event_link_count)
    events: list[LinkEvent] = []
    for index, link in enumerate(selected):
        start = 2 + index * 5
        events.extend((
            LinkEvent(start, link.left, link.right, available=False),
            LinkEvent(start + 1, link.left, link.right,
                      bandwidth_mbps=max(0.001, link.bandwidth_mbps * 0.1)),
            LinkEvent(start + 2, link.left, link.right, available=True,
                      bandwidth_mbps=max(0.001, link.bandwidth_mbps * 0.25)),
            LinkEvent(start + 3, link.left, link.right,
                      bandwidth_mbps=link.bandwidth_mbps, loss_probability=0.15),
            LinkEvent(start + 4, link.left, link.right, loss_probability=0.0),
        ))
    return tuple(sorted(events, key=lambda event: (
        event.step, event.left, event.right
    )))


def run_packet_benchmark(
    config: PacketBenchmarkConfig, seed: int
) -> PacketBenchmarkRun:
    """Run both strategies against exactly the same generated inputs."""
    topology = generate_topology(BenchmarkConfig(
        node_count=config.node_count,
        extra_link_count=config.extra_link_count,
        scenario_count=1,
        failures_per_scenario=0,
        seed=seed,
        topology_family=config.topology_family,
    ))
    messages = generate_packet_workload(config, seed)
    events = generate_packet_events(topology, config, seed)
    packet_config = PacketConfig(
        mtu_bytes=config.mtu_bytes,
        queue_capacity=config.queue_capacity,
        max_steps=config.max_steps,
        tick_duration_ms=config.tick_duration_ms,
        seed=seed,
    )
    adaptive, fixed = run_strategy_comparison(
        topology, messages, events, packet_config
    )
    recovered = sum(
        adaptive_result.status == "delivered"
        and fixed_result.status != "delivered"
        for adaptive_result, fixed_result in zip(adaptive.results, fixed.results)
    )
    return PacketBenchmarkRun(
        seed, adaptive, fixed,
        adaptive.delivery_rate - fixed.delivery_rate,
        recovered,
    )


def run_packet_benchmark_sweep(
    configurations: tuple[PacketBenchmarkConfig, ...],
    seeds: tuple[int, ...],
) -> PacketBenchmarkReport:
    """Run each configuration over a shared, explicit set of unique seeds."""
    if not configurations:
        raise ValueError("at least one packet benchmark configuration is required")
    if not seeds:
        raise ValueError("at least one seed is required")
    if len(set(seeds)) != len(seeds):
        raise ValueError("seeds must be unique")
    points = []
    for config in configurations:
        runs = tuple(run_packet_benchmark(config, seed) for seed in seeds)
        adaptive_rates = tuple(run.adaptive.delivery_rate for run in runs)
        fixed_rates = tuple(run.fixed.delivery_rate for run in runs)
        points.append(PacketBenchmarkPoint(
            config, runs,
            mean(adaptive_rates),
            stdev(adaptive_rates) if len(runs) > 1 else 0.0,
            mean(fixed_rates),
            stdev(fixed_rates) if len(runs) > 1 else 0.0,
            mean(run.adaptive.retransmission_bytes for run in runs),
            mean(run.fixed.retransmission_bytes for run in runs),
            mean(run.adaptive.peak_queue_depth for run in runs),
            mean(run.fixed.peak_queue_depth for run in runs),
            mean(run.recovered_messages for run in runs),
        ))
    return PacketBenchmarkReport(tuple(seeds), tuple(points))


def packet_benchmark_to_json(report: PacketBenchmarkReport) -> str:
    """Serialize aggregate and per-seed metrics for independent analysis."""
    return json.dumps({
        "seeds": list(report.seeds),
        "points": [{
            "configuration": asdict(point.config),
            "aggregate": {
                "mean_adaptive_delivery_rate": point.mean_adaptive_delivery_rate,
                "stdev_adaptive_delivery_rate": point.stdev_adaptive_delivery_rate,
                "mean_fixed_delivery_rate": point.mean_fixed_delivery_rate,
                "stdev_fixed_delivery_rate": point.stdev_fixed_delivery_rate,
                "mean_adaptive_retransmission_bytes": point.mean_adaptive_retransmission_bytes,
                "mean_fixed_retransmission_bytes": point.mean_fixed_retransmission_bytes,
                "mean_adaptive_peak_queue_depth": point.mean_adaptive_peak_queue_depth,
                "mean_fixed_peak_queue_depth": point.mean_fixed_peak_queue_depth,
                "mean_recovered_messages": point.mean_recovered_messages,
            },
            "runs": [{
                "seed": run.seed,
                "adaptive_delivery_rate": run.adaptive.delivery_rate,
                "fixed_delivery_rate": run.fixed.delivery_rate,
                "adaptive_advantage": run.adaptive_advantage,
                "recovered_messages": run.recovered_messages,
                "adaptive_retransmission_bytes": run.adaptive.retransmission_bytes,
                "fixed_retransmission_bytes": run.fixed.retransmission_bytes,
                "adaptive_peak_queue_depth": run.adaptive.peak_queue_depth,
                "fixed_peak_queue_depth": run.fixed.peak_queue_depth,
                "adaptive_steps_executed": run.adaptive.steps_executed,
                "fixed_steps_executed": run.fixed.steps_executed,
                "adaptive_total_bytes_transmitted": run.adaptive.total_bytes_transmitted,
                "fixed_total_bytes_transmitted": run.fixed.total_bytes_transmitted,
                "adaptive_link_events_applied": run.adaptive.link_events_applied,
                "fixed_link_events_applied": run.fixed.link_events_applied,
                "adaptive_queue_depth_by_step": list(run.adaptive.queue_depth_by_step),
                "fixed_queue_depth_by_step": list(run.fixed.queue_depth_by_step),
                "adaptive_messages": [asdict(result) for result in run.adaptive.results],
                "fixed_messages": [asdict(result) for result in run.fixed.results],
            } for run in point.runs],
        } for point in report.points],
    }, indent=2, sort_keys=True)
