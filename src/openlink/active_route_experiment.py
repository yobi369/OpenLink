"""Targeted packet experiment: fail an active route while an alternate remains.

The experiment is a deterministic simulator study, not live-network validation.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from statistics import mean

from .benchmark import BenchmarkConfig, generate_topology
from .dynamic import LinkEvent, PacketConfig, PacketTrafficReport, run_strategy_comparison
from .models import Message
from .topology import NetworkTopology, NoRouteError


@dataclass(frozen=True, slots=True)
class ActiveRouteConfig:
    node_count: int = 12
    extra_link_count: int = 6
    topology_family: str = "ring"
    message_count: int = 4
    payload_bytes: int = 900
    outage_start_step: int = 1
    outage_end_step: int = 25
    max_steps: int = 60
    mtu_bytes: int = 600
    queue_capacity: int = 128
    tick_duration_ms: int = 100

    def __post_init__(self) -> None:
        BenchmarkConfig(
            node_count=self.node_count, extra_link_count=self.extra_link_count,
            scenario_count=1, failures_per_scenario=0,
            topology_family=self.topology_family,
        )
        for name in ("message_count", "payload_bytes", "outage_start_step",
                     "outage_end_step", "max_steps", "mtu_bytes",
                     "queue_capacity", "tick_duration_ms"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.outage_end_step <= self.outage_start_step:
            raise ValueError("outage_end_step must be after outage_start_step")
        if self.max_steps <= self.outage_end_step:
            raise ValueError("max_steps must extend beyond the outage")
        if self.mtu_bytes <= 20:
            raise ValueError("mtu_bytes must exceed the modeled 20-byte header")


@dataclass(frozen=True, slots=True)
class ActiveRouteTrial:
    seed: int
    status: str
    failed_link: tuple[str, str] | None
    initial_route: tuple[str, ...] | None
    alternate_route: tuple[str, ...] | None
    adaptive: PacketTrafficReport | None
    fixed: PacketTrafficReport | None
    skip_reason: str | None = None

    @property
    def adaptive_delivery_rate(self) -> float | None:
        return self.adaptive.delivery_rate if self.adaptive else None

    @property
    def fixed_delivery_rate(self) -> float | None:
        return self.fixed.delivery_rate if self.fixed else None


@dataclass(frozen=True, slots=True)
class ActiveRouteReport:
    config: ActiveRouteConfig
    seeds: tuple[int, ...]
    trials: tuple[ActiveRouteTrial, ...]
    attempted_trials: int
    eligible_trials: int
    adaptive_faster_trials: int
    adaptive_delivery_rate_mean: float
    fixed_delivery_rate_mean: float
    mean_delivery_step_advantage: float


def _scenario(topology: NetworkTopology, source: str, destination: str):
    initial = topology.shortest_latency_route(source, destination).nodes
    candidates = []
    for left, right in zip(initial, initial[1:]):
        view = topology.copy()
        view.set_link_available(left, right, False)
        try:
            alternate = view.shortest_latency_route(source, destination).nodes
        except NoRouteError:
            continue
        if alternate != initial:
            candidates.append(((left, right), alternate))
    if not candidates:
        return initial, None, None
    failed_link, alternate = sorted(candidates, key=lambda item: item[0])[0]
    return initial, failed_link, alternate


def run_active_route_trial(config: ActiveRouteConfig, seed: int) -> ActiveRouteTrial:
    """Run paired adaptive/fixed traffic with an outage on a viable active-path hop."""
    topology = generate_topology(BenchmarkConfig(
        node_count=config.node_count, extra_link_count=config.extra_link_count,
        scenario_count=1, failures_per_scenario=0, seed=seed,
        topology_family=config.topology_family,
    ))
    source = "node-000"
    destination = f"node-{config.node_count - 1:03d}"
    initial, failed_link, alternate = _scenario(topology, source, destination)
    if failed_link is None or alternate is None:
        return ActiveRouteTrial(
            seed, "skipped_no_alternate_path", None, initial, None, None, None,
            "No edge on the initial shortest route can be removed while preserving a route.",
        )
    left, right = failed_link
    events = (
        LinkEvent(config.outage_start_step, left, right, available=False),
        LinkEvent(config.outage_end_step, left, right, available=True),
    )
    messages = tuple(
        Message(f"active-route-{seed}-{index:03d}", source, destination,
                bytes([65 + index % 26]) * config.payload_bytes)
        for index in range(config.message_count)
    )
    packet_config = PacketConfig(
        mtu_bytes=config.mtu_bytes, queue_capacity=config.queue_capacity,
        max_steps=config.max_steps, tick_duration_ms=config.tick_duration_ms,
        seed=seed,
    )
    adaptive, fixed = run_strategy_comparison(topology, messages, events, packet_config)
    return ActiveRouteTrial(
        seed, "completed", failed_link, initial, alternate, adaptive, fixed,
    )


def run_active_route_sweep(
    config: ActiveRouteConfig, seeds: tuple[int, ...]
) -> ActiveRouteReport:
    if not seeds or len(set(seeds)) != len(seeds):
        raise ValueError("seeds must be non-empty and unique")
    trials = tuple(run_active_route_trial(config, seed) for seed in seeds)
    eligible = tuple(trial for trial in trials if trial.status == "completed")
    if not eligible:
        raise ValueError("no seed produced an active route with a viable alternate path")
    adaptive_rates = [trial.adaptive.delivery_rate for trial in eligible if trial.adaptive]
    fixed_rates = [trial.fixed.delivery_rate for trial in eligible if trial.fixed]
    step_advantages = []
    faster = 0
    for trial in eligible:
        assert trial.adaptive is not None and trial.fixed is not None
        adaptive_steps = [r.delivered_step for r in trial.adaptive.results
                          if r.status == "delivered" and r.delivered_step is not None]
        fixed_steps = [r.delivered_step for r in trial.fixed.results
                       if r.status == "delivered" and r.delivered_step is not None]
        if adaptive_steps and fixed_steps:
            advantage = mean(fixed_steps) - mean(adaptive_steps)
            step_advantages.append(advantage)
            faster += advantage > 0
    return ActiveRouteReport(
        config, seeds, trials, len(trials), len(eligible), faster,
        mean(adaptive_rates), mean(fixed_rates),
        mean(step_advantages) if step_advantages else 0.0,
    )


def active_route_report_to_json(report: ActiveRouteReport) -> str:
    return json.dumps({
        "experiment": "targeted_active_route_outage",
        "scope": "deterministic discrete-time simulation; not live-network validation",
        "configuration": asdict(report.config),
        "seeds": list(report.seeds),
        "summary": {
            "attempted_trials": report.attempted_trials,
            "eligible_trials": report.eligible_trials,
            "skipped_trials": report.attempted_trials - report.eligible_trials,
            "adaptive_faster_trials": report.adaptive_faster_trials,
            "mean_adaptive_delivery_rate": report.adaptive_delivery_rate_mean,
            "mean_fixed_delivery_rate": report.fixed_delivery_rate_mean,
            "mean_delivery_step_advantage_fixed_minus_adaptive":
                report.mean_delivery_step_advantage,
        },
        "trials": [{
            "seed": trial.seed, "status": trial.status,
            "failed_link": trial.failed_link,
            "initial_route": trial.initial_route,
            "alternate_route": trial.alternate_route,
            "skip_reason": trial.skip_reason,
            "adaptive": asdict(trial.adaptive) if trial.adaptive else None,
            "fixed": asdict(trial.fixed) if trial.fixed else None,
        } for trial in report.trials],
    }, indent=2, sort_keys=True)
