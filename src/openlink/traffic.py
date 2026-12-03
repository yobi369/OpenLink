"""Deterministic bounded store-and-forward traffic workload simulation.

Messages are serialized incrementally over links. Partial hop progress is
retained across ticks; this remains a synthetic model, not packet forwarding.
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
    bytes_transmitted: int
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
    total_bytes_transmitted: int


# Queue item: message, completed hops, wait ticks, bytes sent on current hop,
# and pinned next node (None until the first byte is serialized).
_QueueItem = tuple[Message, int, int, int, str | None]


def run_traffic_workload(
    topology: NetworkTopology,
    messages: tuple[Message, ...],
    config: TrafficConfig = TrafficConfig(),
) -> TrafficReport:
    """Run a bounded FIFO store-and-forward workload.

    Link capacity is a shared, bidirectional per-tick byte budget. Messages
    consume that budget incrementally; partial progress survives tick
    boundaries. Once a message starts a hop, it remains pinned to that
    neighbour until the hop completes, even if another route becomes
    available. A link outage pauses that in-flight hop rather than discarding
    already serialized bytes. Newly forwarded messages are not processed
    again until the next tick.
    """
    if len({message.message_id for message in messages}) != len(messages):
        raise ValueError("message_id values must be unique")

    node_ids = {node.node_id for node in topology.nodes}
    for message in messages:
        if message.source not in node_ids or message.destination not in node_ids:
            raise KeyError(f"unknown endpoint for message: {message.message_id}")
        if not isinstance(message.payload, bytes):
            raise TypeError("message payload must be bytes")

    queues: dict[str, deque[_QueueItem]] = {
        node_id: deque() for node_id in sorted(node_ids)
    }
    outcomes: dict[str, TrafficMessageResult] = {}
    peak_depth = 0
    transmitted: dict[str, int] = {message.message_id: 0 for message in messages}

    for message in messages:
        queue = queues[message.source]
        if len(queue) >= config.queue_capacity:
            outcomes[message.message_id] = TrafficMessageResult(
                message.message_id, "rejected", None, 0, 0, 0,
                "source queue capacity exceeded",
            )
        else:
            queue.append((message, 0, 0, 0, None))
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
                message, hops, waited, sent_on_hop, pinned_next = queue.popleft()

                if node_id == message.destination:
                    outcomes[message.message_id] = TrafficMessageResult(
                        message.message_id, "delivered", step - 1, hops, waited,
                        transmitted[message.message_id],
                    )
                    continue

                if pinned_next is None:
                    try:
                        route = topology.shortest_latency_route(
                            node_id, message.destination
                        )
                    except NoRouteError:
                        queue.append((message, hops, waited + 1, 0, None))
                        continue
                    next_node = route.nodes[1]
                else:
                    next_node = pinned_next

                edge = frozenset((node_id, next_node))
                link = link_by_edge[edge]
                if not link.available:
                    queue.append(
                        (message, hops, waited + 1, sent_on_hop, next_node)
                    )
                    continue

                target_queue = queues[next_node]
                if sent_on_hop == 0 and len(target_queue) >= config.queue_capacity:
                    queue.append((message, hops, waited + 1, 0, None))
                    continue

                required = len(message.payload)
                available = remaining_bytes[edge]
                if required == 0:
                    progress = 0
                else:
                    progress = min(required - sent_on_hop, available)

                if progress:
                    remaining_bytes[edge] -= progress
                    sent_on_hop += progress
                    transmitted[message.message_id] += progress

                if sent_on_hop < required:
                    queue.append(
                        (message, hops, waited, sent_on_hop, next_node)
                    )
                    continue

                if len(target_queue) >= config.queue_capacity:
                    # The first byte was admitted only when space existed.
                    # Other traffic may fill the queue before this transfer
                    # completes; preserve the completed frame at the sender.
                    queue.append(
                        (message, hops, waited + 1, sent_on_hop, next_node)
                    )
                    continue

                target_queue.append((message, hops + 1, waited, 0, None))
                peak_depth = max(peak_depth, len(target_queue))

        for node_id, queue in queues.items():
            retained: deque[_QueueItem] = deque()
            while queue:
                message, hops, waited, sent_on_hop, pinned_next = queue.popleft()
                if message.message_id in outcomes:
                    continue
                if node_id == message.destination:
                    outcomes[message.message_id] = TrafficMessageResult(
                        message.message_id, "delivered", step, hops, waited,
                        transmitted[message.message_id],
                    )
                    continue
                if step >= config.max_steps:
                    outcomes[message.message_id] = TrafficMessageResult(
                        message.message_id, "expired", None, hops, waited,
                        transmitted[message.message_id],
                        "maximum simulation steps reached",
                    )
                else:
                    retained.append(
                        (message, hops, waited, sent_on_hop, pinned_next)
                    )
            queue.extend(retained)

    for message in messages:
        if message.message_id not in outcomes:
            outcomes[message.message_id] = TrafficMessageResult(
                message.message_id, "expired", None, 0, config.max_steps,
                transmitted[message.message_id],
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
        total_bytes_transmitted=sum(transmitted.values()),
    )
