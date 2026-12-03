"""Deterministic packet-level simulation under time-varying link conditions.

This is a discrete-time research model: packets are simulated units with MTU
fragmentation, serialization, loss, timeout/retry, and destination reassembly.
It is not a kernel IP stack or a wire-compatible network implementation.
"""
from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass
from math import isfinite

from .models import Link, Message
from .topology import NetworkTopology, NoRouteError


@dataclass(frozen=True, slots=True)
class LinkEvent:
    """A link-state change applied before the specified one-based tick."""

    step: int
    left: str
    right: str
    available: bool | None = None
    bandwidth_mbps: float | None = None
    loss_probability: float | None = None

    def __post_init__(self) -> None:
        if isinstance(self.step, bool) or not isinstance(self.step, int) or self.step < 1:
            raise ValueError("event step must be a positive integer")
        if not self.left or not self.right or self.left == self.right:
            raise ValueError("event must identify two distinct link endpoints")
        if self.available is not None and not isinstance(self.available, bool):
            raise ValueError("available must be bool or None")
        if self.bandwidth_mbps is not None and (not isfinite(self.bandwidth_mbps) or self.bandwidth_mbps <= 0):
            raise ValueError("bandwidth_mbps must be positive")
        if self.loss_probability is not None and not 0 <= self.loss_probability <= 1:
            raise ValueError("loss_probability must be between 0 and 1")


@dataclass(frozen=True, slots=True)
class PacketConfig:
    """Packetization, queue, retry, and simulation bounds."""

    mtu_bytes: int = 600
    header_bytes: int = 20
    tick_duration_ms: int = 100
    queue_capacity: int = 128
    retransmission_timeout_steps: int = 2
    max_retries: int = 5
    max_steps: int = 200
    seed: int = 20261203

    def __post_init__(self) -> None:
        for name in ("mtu_bytes", "tick_duration_ms", "queue_capacity",
                     "retransmission_timeout_steps", "max_steps"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if isinstance(self.header_bytes, bool) or not isinstance(self.header_bytes, int):
            raise ValueError("header_bytes must be an integer")
        if self.header_bytes < 0 or self.header_bytes >= self.mtu_bytes:
            raise ValueError("header_bytes must be non-negative and smaller than mtu_bytes")
        if isinstance(self.max_retries, bool) or not isinstance(self.max_retries, int):
            raise ValueError("max_retries must be an integer")
        if self.max_retries < 0:
            raise ValueError("max_retries must be non-negative")


@dataclass(frozen=True, slots=True)
class PacketMessageResult:
    message_id: str
    status: str
    delivered_step: int | None
    packets_total: int
    packets_delivered: int
    retransmissions: int
    bytes_transmitted: int
    queue_wait_steps: int
    recovery_steps: int | None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class PacketTrafficReport:
    strategy: str
    results: tuple[PacketMessageResult, ...]
    steps_executed: int
    delivered: int
    rejected: int
    expired: int
    peak_queue_depth: int
    queue_depth_by_step: tuple[int, ...]
    total_bytes_transmitted: int
    retransmission_bytes: int
    link_events_applied: int

    @property
    def delivery_rate(self) -> float:
        """Fraction of submitted messages delivered within the simulation horizon."""
        return self.delivered / len(self.results) if self.results else 0.0


@dataclass(slots=True)
class _Packet:
    message: Message
    index: int
    payload_size: int
    offset: int = 0
    attempts: int = 0
    ready_step: int = 1
    pinned_next: str | None = None
    route: tuple[str, ...] | None = None
    first_blocked_step: int | None = None
    wait_steps: int = 0


def _packet_sizes(message: Message, payload_limit: int) -> list[int]:
    if not message.payload:
        return [0]
    return [min(payload_limit, len(message.payload) - offset)
            for offset in range(0, len(message.payload), payload_limit)]


def run_packet_workload(
    topology: NetworkTopology,
    messages: tuple[Message, ...],
    events: tuple[LinkEvent, ...] = (),
    config: PacketConfig = PacketConfig(),
    strategy: str = "adaptive",
) -> PacketTrafficReport:
    """Run packet fragmentation, loss/retry, reassembly, and link-event simulation.

    A packet's serialized byte offset and selected next hop survive outages.
    Loss is decided only after a complete packet has crossed a link; a lost
    packet is retransmitted from the sending node after its configured timeout.
    """
    if strategy not in {"adaptive", "fixed"}:
        raise ValueError("strategy must be 'adaptive' or 'fixed'")
    if len({m.message_id for m in messages}) != len(messages):
        raise ValueError("message_id values must be unique")
    nodes = {node.node_id for node in topology.nodes}
    for message in messages:
        if message.source not in nodes or message.destination not in nodes:
            raise KeyError(f"unknown endpoint for message: {message.message_id}")
    edge_map = {frozenset((link.left, link.right)): link for link in topology.links}
    for event in events:
        edge = frozenset((event.left, event.right))
        if edge not in edge_map:
            raise KeyError(f"event references unknown link: {event.left} <-> {event.right}")
    loss_map = {edge: 0.0 for edge in edge_map}
    ordered_events = tuple(sorted(events, key=lambda e: (e.step, e.left, e.right)))
    events_by_step: dict[int, list[LinkEvent]] = {}
    for event in ordered_events:
        events_by_step.setdefault(event.step, []).append(event)

    queues: dict[str, deque[_Packet]] = {node: deque() for node in sorted(nodes)}
    packet_totals: dict[str, int] = {}
    delivered_packets: dict[str, set[int]] = {m.message_id: set() for m in messages}
    transmitted: dict[str, int] = {m.message_id: 0 for m in messages}
    retrans_bytes: dict[str, int] = {m.message_id: 0 for m in messages}
    retransmissions: dict[str, int] = {m.message_id: 0 for m in messages}
    waits: dict[str, int] = {m.message_id: 0 for m in messages}
    first_blocked: dict[str, int | None] = {m.message_id: None for m in messages}
    first_resumed: dict[str, int | None] = {m.message_id: None for m in messages}
    outcomes: dict[str, PacketMessageResult] = {}
    fixed_routes: dict[str, tuple[str, ...] | None] = {}
    payload_limit = config.mtu_bytes - config.header_bytes

    for message in messages:
        sizes = _packet_sizes(message, payload_limit)
        packet_totals[message.message_id] = len(sizes)
        try:
            fixed_routes[message.message_id] = topology.shortest_latency_route(
                message.source, message.destination
            ).nodes
        except NoRouteError:
            fixed_routes[message.message_id] = None
        if len(queues[message.source]) + len(sizes) > config.queue_capacity:
            outcomes[message.message_id] = PacketMessageResult(
                message.message_id, "rejected", None, len(sizes), 0, 0, 0, 0,
                None, "source packet queue capacity exceeded")
            continue
        for index, size in enumerate(sizes):
            queues[message.source].append(
                _Packet(message, index, size, route=fixed_routes[message.message_id])
            )

    peak = max((len(q) for q in queues.values()), default=0)
    queue_history: list[int] = []
    applied = 0
    steps = 0
    for step in range(1, config.max_steps + 1):
        if all(not q for q in queues.values()):
            break
        steps = step
        for event in events_by_step.get(step, ()):
            edge = frozenset((event.left, event.right))
            old = edge_map[edge]
            edge_map[edge] = Link(
                old.left, old.right, old.latency_ms,
                event.bandwidth_mbps if event.bandwidth_mbps is not None else old.bandwidth_mbps,
                event.available if event.available is not None else old.available,
                )
            # Loss probability is held separately because Link is a topology model.
            if event.loss_probability is not None:
                loss_map[edge] = event.loss_probability
            applied += 1
        budgets = {
            edge: int(link.bandwidth_mbps * 125 * config.tick_duration_ms)
            if link.available else 0 for edge, link in edge_map.items()
        }
        tick_counts = {node: len(queue) for node, queue in queues.items()}
        for node in sorted(queues):
            queue = queues[node]
            for _ in range(tick_counts[node]):
                packet = queue.popleft()
                message = packet.message
                mid = message.message_id
                if mid in outcomes:
                    continue
                if packet.ready_step > step:
                    packet.wait_steps += 1
                    waits[mid] += 1
                    queue.append(packet)
                    continue
                if node == message.destination:
                    delivered_packets[mid].add(packet.index)
                    if len(delivered_packets[mid]) == packet_totals[mid]:
                        outcomes[mid] = PacketMessageResult(
                            mid, "delivered", step, packet_totals[mid],
                            len(delivered_packets[mid]), retransmissions[mid],
                            transmitted[mid], waits[mid],
                            (first_resumed[mid] - first_blocked[mid]) if first_blocked[mid] is not None
                            and first_resumed[mid] is not None else None)
                    continue

                next_node = packet.pinned_next
                if next_node is None:
                    if strategy == "adaptive":
                        try:
                            route = topology_from_state(topology, edge_map).shortest_latency_route(
                                node, message.destination
                            ).nodes
                        except NoRouteError:
                            route = None
                    else:
                        route = packet.route
                    if route is None or node not in route or route.index(node) >= len(route) - 1:
                        packet.wait_steps += 1
                        waits[mid] += 1
                        if first_blocked[mid] is None:
                            first_blocked[mid] = step
                        queue.append(packet)
                        continue
                    next_node = route[route.index(node) + 1]
                edge = frozenset((node, next_node))
                link = edge_map[edge]
                if not link.available:
                    packet.pinned_next = next_node
                    packet.wait_steps += 1
                    waits[mid] += 1
                    if first_blocked[mid] is None:
                        first_blocked[mid] = step
                    queue.append(packet)
                    continue
                target = queues[next_node]
                if packet.offset == 0 and len(target) >= config.queue_capacity:
                    packet.wait_steps += 1
                    waits[mid] += 1
                    queue.append(packet)
                    continue
                packet_wire_size = packet.payload_size + config.header_bytes
                sent = min(packet_wire_size - packet.offset, budgets[edge])
                if sent:
                    packet.offset += sent
                    budgets[edge] -= sent
                    transmitted[mid] += sent
                    if first_blocked[mid] is not None and first_resumed[mid] is None:
                        first_resumed[mid] = step
                    if packet.attempts:
                        retrans_bytes[mid] += sent
                if packet.offset < packet_wire_size:
                    packet.pinned_next = next_node
                    queue.append(packet)
                    continue
                packet.offset = 0
                packet.pinned_next = None
                loss_key = f"{config.seed}:{step}:{mid}:{packet.index}:{packet.attempts}:{node}:{next_node}"
                lost = random.Random(loss_key).random() < loss_map.get(edge, 0.0)
                if lost:
                    packet.attempts += 1
                    retransmissions[mid] += 1
                    if packet.attempts > config.max_retries:
                        outcomes[mid] = PacketMessageResult(
                            mid, "expired", None, packet_totals[mid],
                            len(delivered_packets[mid]), retransmissions[mid],
                            transmitted[mid], waits[mid], None,
                            "maximum packet retransmissions exceeded")
                        continue
                    packet.ready_step = step + config.retransmission_timeout_steps
                    queue.append(packet)
                    continue
                packet.attempts = 0
                if len(target) >= config.queue_capacity:
                    packet.ready_step = step + 1
                    queue.append(packet)
                else:
                    target.append(packet)
                    peak = max(peak, len(target))
        depth = sum(len(q) for q in queues.values())
        queue_history.append(depth)
        peak = max(peak, depth)

    for message in messages:
        mid = message.message_id
        if mid not in outcomes:
            outcomes[mid] = PacketMessageResult(
                mid, "expired", None, packet_totals[mid],
                len(delivered_packets[mid]), retransmissions[mid], transmitted[mid],
                waits[mid], None, "maximum simulation steps reached")
    results = tuple(outcomes[m.message_id] for m in messages)
    return PacketTrafficReport(
        strategy, results, steps,
        sum(r.status == "delivered" for r in results),
        sum(r.status == "rejected" for r in results),
        sum(r.status == "expired" for r in results),
        peak, tuple(queue_history),
        sum(transmitted.values()), sum(retrans_bytes.values()), applied)


def topology_from_state(
    original: NetworkTopology, links: dict[frozenset[str], Link]
) -> NetworkTopology:
    """Create a route view with the current simulated link availability/metrics."""
    view = NetworkTopology()
    for node in original.nodes:
        view.add_node(node)
    for link in links.values():
        view.add_link(link)
    return view


def run_strategy_comparison(
    topology: NetworkTopology,
    messages: tuple[Message, ...],
    events: tuple[LinkEvent, ...] = (),
    config: PacketConfig = PacketConfig(),
) -> tuple[PacketTrafficReport, PacketTrafficReport]:
    """Run adaptive and fixed-route strategies with identical seeded inputs."""
    adaptive = run_packet_workload(topology, messages, events, config, "adaptive")
    fixed = run_packet_workload(topology, messages, events, config, "fixed")
    return adaptive, fixed

