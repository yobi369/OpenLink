"""Deterministic recovery of in-flight federated messages under policy and domain failures.

This is an in-memory discrete-time simulation. Relay checkpoints are explicit return
state; they are not durable storage across process restarts.
"""
from __future__ import annotations

from dataclasses import dataclass, replace

from .federation import FederationRegistry, select_federated_route
from .relay import FederatedMessage, RelayHopTrace
from .topology import NetworkTopology


_EVENT_TYPES = {
    "domain_down", "domain_up", "peering_withdraw", "peering_restore",
    "link_down", "link_up",
}


@dataclass(frozen=True, slots=True)
class FederationFailureEvent:
    """A scheduled domain, peering, or link state transition."""

    step: int
    event_type: str
    target: str
    peer: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.step, bool) or not isinstance(self.step, int) or self.step < 0:
            raise ValueError("event step must be a non-negative integer")
        if self.event_type not in _EVENT_TYPES:
            raise ValueError("unsupported federation failure event type")
        if not self.target.strip():
            raise ValueError("event target must not be empty")
        needs_peer = self.event_type in {
            "peering_withdraw", "peering_restore", "link_down", "link_up"
        }
        if needs_peer and (self.peer is None or not self.peer.strip()):
            raise ValueError("this event type requires a peer")
        if not needs_peer and self.peer is not None:
            raise ValueError("domain events must not specify a peer")


@dataclass(frozen=True, slots=True)
class RecoveryCheckpoint:
    """Immutable in-memory progress that can be supplied to a later recovery call."""

    message_id: str
    current_node: str
    completed_nodes: tuple[str, ...]
    hop_trace: tuple[RelayHopTrace, ...]
    first_failure_step: int | None
    retry_count: int
    route_changes: int
    last_route: tuple[str, ...] | None
    last_step: int


@dataclass(frozen=True, slots=True)
class FederationRecoveryResult:
    """Message outcome and reproducible recovery metrics."""

    status: str
    delivered: bool
    reason: str
    delivered_step: int | None
    delivery_rate: float
    recovery_time_steps: int | None
    retry_count: int
    route_changes: int
    duplicate_suppressions: int
    checkpoint: RecoveryCheckpoint
    seen_message_ids: frozenset[str]


def _apply_event(
    topology: NetworkTopology,
    registry: FederationRegistry,
    event: FederationFailureEvent,
) -> FederationRegistry:
    if event.event_type in {"domain_down", "domain_up"}:
        enabled = event.event_type == "domain_up"
        found = False
        domains = []
        for domain in registry.domains:
            if domain.domain_id == event.target:
                domains.append(replace(domain, enabled=enabled))
                found = True
            else:
                domains.append(domain)
        if not found:
            raise KeyError(f"unknown event domain: {event.target}")
        return replace(registry, domains=tuple(domains))

    if event.event_type in {"peering_withdraw", "peering_restore"}:
        agreement = registry.agreement(event.target, event.peer or "")
        if agreement is None:
            raise KeyError(f"unknown peering agreement: {event.target} <-> {event.peer}")
        enabled = event.event_type == "peering_restore"
        agreements = tuple(
            replace(item, enabled=enabled) if item.domain_pair == agreement.domain_pair else item
            for item in registry.agreements
        )
        return replace(registry, agreements=agreements)

    topology.set_link_available(
        event.target, event.peer or "", event.event_type == "link_up"
    )
    return registry


def run_federation_recovery(
    topology: NetworkTopology,
    registry: FederationRegistry,
    message: FederatedMessage,
    events: tuple[FederationFailureEvent, ...],
    seen_message_ids: frozenset[str] = frozenset(),
    checkpoint: RecoveryCheckpoint | None = None,
) -> FederationRecoveryResult:
    """Advance a message one hop per tick, retaining completed-hop checkpoints.

    Events are applied before forwarding at their scheduled step. When a route
    disappears, the next attempt starts at the last successfully reached node;
    completed hops are never replayed. Expiry is exclusive.
    """
    if not isinstance(events, tuple):
        raise TypeError("events must be a tuple")
    if tuple(sorted(events, key=lambda item: item.step)) != events:
        raise ValueError("events must be ordered by non-decreasing step")
    if not isinstance(seen_message_ids, frozenset):
        raise TypeError("seen_message_ids must be a frozenset")
    if any(not isinstance(item, str) or not item.strip() for item in seen_message_ids):
        raise ValueError("seen_message_ids must contain non-empty strings")
    if checkpoint is None:
        checkpoint = RecoveryCheckpoint(
            message.message_id, message.source, (message.source,), (), None, 0, 0, None,
            message.created_step - 1,
        )
    elif checkpoint.message_id != message.message_id:
        raise ValueError("checkpoint message_id does not match message")
    elif checkpoint.current_node not in {node.node_id for node in topology.nodes}:
        raise ValueError("checkpoint current_node is not in topology")

    def result(status: str, reason: str, delivered_step: int | None,
               state: RecoveryCheckpoint, seen: frozenset[str]) -> FederationRecoveryResult:
        delivered = status == "delivered"
        recovery_time = (
            delivered_step - state.first_failure_step
            if delivered and state.first_failure_step is not None else None
        )
        return FederationRecoveryResult(
            status, delivered, reason, delivered_step, float(delivered), recovery_time,
            state.retry_count, state.route_changes, int(status == "duplicate"), state, seen,
        )

    if message.message_id in seen_message_ids:
        return result("duplicate", "message ID has already been delivered", None,
                      checkpoint, seen_message_ids)
    if checkpoint.current_node == message.destination:
        return result("delivered", "message was already at its destination", checkpoint.last_step,
                      checkpoint, seen_message_ids | {message.message_id})

    active_topology = topology.copy()
    active_registry = registry
    current = checkpoint
    event_index = 0
    trace = list(current.hop_trace)
    completed = list(current.completed_nodes)
    current_node = current.current_node
    first_failure = current.first_failure_step
    retries = current.retry_count
    route_changes = current.route_changes
    last_route = current.last_route

    start_step = max(message.created_step, current.last_step + 1)
    for step in range(start_step, message.expires_at_step):
        while event_index < len(events) and events[event_index].step == step:
            event = events[event_index]
            active_registry = _apply_event(active_topology, active_registry, event)
            if first_failure is None:
                first_failure = step
            event_index += 1

        nodes = {node.node_id: node for node in active_topology.nodes}
        current_domain = active_registry.domain(nodes[current_node].domain_id)
        if not current_domain.enabled:
            retries += 1
            if first_failure is None:
                first_failure = step
            continue

        decision = select_federated_route(
            active_topology, current_node, message.destination, active_registry,
            len(message.payload),
        )
        if not decision.authorized or decision.route is None:
            retries += 1
            if first_failure is None:
                first_failure = step
            continue

        route = decision.route.nodes
        if last_route is not None and route != last_route:
            route_changes += 1
        last_route = route
        next_node = route[1]
        left_domain = active_registry.domain(nodes[current_node].domain_id)
        right_domain = active_registry.domain(nodes[next_node].domain_id)
        crosses = left_domain.domain_id != right_domain.domain_id
        trace.append(RelayHopTrace(
            step, current_node, next_node, left_domain.domain_id, right_domain.domain_id,
            crosses, True,
            "intra-domain forwarding permitted" if not crosses
            else "bilateral peering policy permitted this boundary",
        ))
        current_node = next_node
        completed.append(current_node)
        current = RecoveryCheckpoint(
            message.message_id, current_node, tuple(completed), tuple(trace), first_failure,
            retries, route_changes, last_route, step,
        )
        if current_node == message.destination:
            return result(
                "delivered", "message delivered after policy-checked recovery", step,
                current, seen_message_ids | {message.message_id},
            )

    final_checkpoint = RecoveryCheckpoint(
        message.message_id, current_node, tuple(completed), tuple(trace), first_failure,
        retries, route_changes, last_route, min(message.expires_at_step - 1,
        max(current.last_step, start_step - 1)),
    )
    return result(
        "expired", "message expired before a policy-approved route completed", None,
        final_checkpoint, seen_message_ids,
    )
