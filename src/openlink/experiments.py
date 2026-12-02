"""Reproducible failure experiments for the OpenLink simulator.

All failures are injected into an isolated topology copy. No real network
traffic or device state is touched.
"""

from __future__ import annotations

from dataclasses import dataclass

from .models import DeliveryRecord, Message
from .simulator import deliver_message
from .topology import NetworkTopology, NoRouteError


@dataclass(frozen=True, slots=True)
class FailureScenario:
    """A deterministic set of link and node failures for one experiment."""

    failed_links: tuple[tuple[str, str], ...] = ()
    failed_nodes: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ExperimentResult:
    """Outcomes for adaptive routing and a fixed-route baseline."""

    scenario: FailureScenario
    adaptive_delivery: DeliveryRecord
    baseline_delivered: bool
    baseline_route: tuple[str, ...] | None
    recovery_steps: int | None


@dataclass(frozen=True, slots=True)
class ExperimentSummary:
    """Aggregate metrics for a reproducible batch of scenarios."""

    attempts: int
    adaptive_deliveries: int
    baseline_deliveries: int
    adaptive_delivery_ratio: float
    baseline_delivery_ratio: float
    recovered_deliveries: int


def run_experiment(
    topology: NetworkTopology,
    message: Message,
    scenario: FailureScenario,
) -> ExperimentResult:
    """Inject failures into a copy and compare adaptive routing with fixed route.

    A recovery step represents one deterministic route recomputation after
    failure injection. It is not a wall-clock recovery-time measurement.
    """
    baseline_route = topology.shortest_latency_route(message.source, message.destination)
    isolated = topology.copy()

    for node_id in scenario.failed_nodes:
        if node_id not in {node.node_id for node in isolated.nodes}:
            raise KeyError(f"unknown failed node: {node_id}")
        for link in isolated.links:
            if node_id in (link.left, link.right) and link.available:
                isolated.set_link_available(link.left, link.right, False)

    for left, right in scenario.failed_links:
        isolated.set_link_available(left, right, False)

    baseline_delivered = isolated.is_route_available(baseline_route.nodes)
    adaptive = deliver_message(isolated, message)
    recovery_steps = 1 if adaptive.delivered and not baseline_delivered else None

    return ExperimentResult(
        scenario=scenario,
        adaptive_delivery=adaptive,
        baseline_delivered=baseline_delivered,
        baseline_route=baseline_route.nodes,
        recovery_steps=recovery_steps,
    )


def run_experiments(
    topology: NetworkTopology,
    message: Message,
    scenarios: tuple[FailureScenario, ...],
) -> tuple[tuple[ExperimentResult, ...], ExperimentSummary]:
    """Run scenarios in supplied order and return deterministic aggregate metrics."""
    if not scenarios:
        raise ValueError("at least one failure scenario is required")

    results = tuple(run_experiment(topology, message, item) for item in scenarios)
    attempts = len(results)
    adaptive_count = sum(item.adaptive_delivery.delivered for item in results)
    baseline_count = sum(item.baseline_delivered for item in results)
    recovered = sum(item.recovery_steps is not None for item in results)
    summary = ExperimentSummary(
        attempts=attempts,
        adaptive_deliveries=adaptive_count,
        baseline_deliveries=baseline_count,
        adaptive_delivery_ratio=adaptive_count / attempts,
        baseline_delivery_ratio=baseline_count / attempts,
        recovered_deliveries=recovered,
    )
    return results, summary
