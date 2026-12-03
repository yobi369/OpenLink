"""Deterministic bounded store-and-forward traffic workload simulation.

This module models message queues and per-tick link capacity in synthetic
networks. It never transmits real packets or interacts with live devices.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from .models import Message
from .topology import NetworkTopology, NoRouteError


@dataclass(frozen=True, slots=True)
class TrafficConfig:
    """Discrete-time limits for one traffic workload."""

    tick_duration_ms: int = 1000
    queue_capacity: int = 32
    max_steps: int = 100

    def __post_init__(self) -> None:
        for name, value in (
            ("tick_duration_ms", self.tick_duration_ms),
            ("queue_capacity", self.queue_capacity),
            ("max_steps", self.max_steps),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")


@dataclass(frozen=True, slots=True)
class TrafficMessageResult:
    """Terminal outcome for one submitted message."""

    message_id: str
    status: str
    delivered_step: int | None
    hops: int
    queue_wait_steps: int
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class TrafficReport:
    """Deterministic outcomes and aggregate workload counters."""

    results: tuple[TrafficMessageResult, ...]
    steps_executed: int
    delivered: int
    rejected: int
    expired: int
    peak_queue_depth: int


def run_traffic_workload(
    topology: NetworkTopology,
    messages: tuple[Message, ...],
    config: TrafficConfig = TrafficConfig(),
) -> TrafficReport:
    """Run a bounded FIFO, store-and-forward workload for at most max_steps.

    Every hop is an atomic message transfer. A message must fit within that
    link's per-tick byte budget; fragmentation is intentionally not modelled.
    Link budgets are shared by both directions during each tick. Nodes process
    only queue entries present at the beginning of a tick, so a message
    advances at most one hop per tick. Queue admission is deterministic in
    input order; forwarding is FIFO within each node.
    """
    if len({message.message_id for message in messages}) != len(messages):
        raise ValueError("message_id values must be unique")

    node_ids = {node.node_id for node in topology.nodes}
    for message in messages:
        if message.source not in node_ids or message.destination not in node_ids:
            raise KeyError(f"unknown endpoint for message: {message.message_id}")
        if not isinstance(message.payload, bytes):
            raise TypeError("message payload must be bytes")

    queues: dict[str, deque[tuple[Message, int, int]]] = {
        node_id: deque() for node_id in sorted(node_ids)
    }
    outcomes: dict[str, TrafficMessageResult] = {}
    peak_depth = 0

    for message in messages:
        queue = queues[message.source]
        if len(queue) >= config.queue_capacity:
            outcomes[message.message_id] = TrafficMessageResult(
                message.message_id, "rejected", None, 0, 0,
                "source queue capacity exceeded",
            )
        else:
            queue.append((message, 0, 0))
            peak_depth = max(peak_depth, len(queue))

    link_by_edge = {
        frozenset((link.left, link.right)): link for link in topology.links
    }
    steps_executed = 0

    for step in range(1, config.max_steps + 1):
        if not any(queues.values()):
            break
        steps_executed = step
        remaining_bytes = {
            edge: int(link.bandwidth_mbps * 125 * config.tick_duration_ms)
            if link.available else 0
            for edge, link in link_by_edge.items()
        }
        tick_counts = {node_id: len(queue) for node_id, queue in queues.items()}

        for node_id in sorted(queues):
            queue = queues[node_id]
            for _ in range(tick_counts[node_id]):
                message, hops, waited = queue.popleft()
                if node_id == message.destination:
                    outcomes[message.message_id] = TrafficMessageResult(
                        message.message_id, "delivered", step - 1, hops, waited,
                    )
                    continue
                try:
                    route = topology.shortest_latency_route(
                        node_id, message.destination
                    )
                except NoRouteError:
                    queue.append((message, hops, waited + 1))
                    continue

                next_node = route.nodes[1]
                edge = frozenset((node_id, next_node))
                link = link_by_edge[edge]
                required = len(message.payload)
                if (
                    not link.available
                    or remaining_bytes[edge] < required
                    or len(queues[next_node]) >= config.queue_capacity
                ):
                    queue.append((message, hops, waited + 1))
                    continue
                remaining_bytes[edge] -= required
                queues[next_node].append((message, hops + 1, waited))
                peak_depth = max(peak_depth, len(queues[next_node]))

        for queue in queues.values():
            retained = deque()
            while queue:
                message, hops, waited = queue.popleft()
                if message.message_id in outcomes:
                    continue
                if step >= config.max_steps:
                    outcomes[message.message_id] = TrafficMessageResult(
                        message.message_id, "expired", None, hops, waited,
                        "maximum simulation steps reached",
                    )
                else:
                    retained.append((message, hops, waited))
            queue.extend(retained)

    for message in messages:
        if message.message_id not in outcomes:
            outcomes[message.message_id] = TrafficMessageResult(
                message.message_id, "expired", None, 0, config.max_steps,
                "maximum simulation steps reached",
            )

    ordered = tuple(outcomes[message.message_id] for message in messages)
    return TrafficReport(
        results=ordered,
        steps_executed=steps_executed,
        delivered=sum(item.status == "delivered" for item in ordered),
        rejected=sum(item.status == "rejected" for item in ordered),
        expired=sum(item.status == "expired" for item in ordered),
        peak_queue_depth=peak_depth,
    )
