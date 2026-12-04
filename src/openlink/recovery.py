"""Deterministic recovery of in-flight federated messages under domain failures.

This is an in-memory discrete-time simulation. Checkpoints explicitly retain relay
progress and the simulated policy/link snapshot; they are not durable disk storage.
"""
from __future__ import annotations

from dataclasses import dataclass, replace

from .federation import (
    FederationDomain, FederationRegistry, PeeringAgreement, select_federated_route,
)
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
    """Immutable relay progress and simulated network state for a later call."""

    message_id: str
    current_node: str
    completed_nodes: tuple[str, ...]
    hop_trace: tuple[RelayHopTrace, ...]
    first_failure_step: int | None
    retry_count: int
    route_changes: int
    last_route: tuple[str, ...] | None
    last_step: int
    domains: tuple[FederationDomain, ...]
    agreements: tuple[PeeringAgreement, ...]
    link_states: tuple[tuple[str, str, bool], ...]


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



@dataclass(frozen=True, slots=True)
class FederationRecoverySummary:
    """Aggregate delivery and recovery metrics across independent message trials."""

    attempted_messages: int
    delivered_messages: int
    delivery_rate: float
    mean_recovery_time_steps: float | None
    total_retries: int
    total_route_changes: int
    duplicate_suppressions: int


def summarize_federation_recovery(
    results: tuple[FederationRecoveryResult, ...],
) -> FederationRecoverySummary:
    """Aggregate single-message outcomes without implying statistical significance."""
    if not isinstance(results, tuple) or not results:
        raise ValueError("results must be a non-empty tuple")
    if any(not isinstance(item, FederationRecoveryResult) for item in results):
        raise TypeError("results must contain FederationRecoveryResult values")
    delivered = sum(item.delivered for item in results)
    recovery_times = [
        item.recovery_time_steps for item in results
        if item.delivered and item.recovery_time_steps is not None
    ]
    return FederationRecoverySummary(
        attempted_messages=len(results),
        delivered_messages=delivered,
        delivery_rate=delivered / len(results),
        mean_recovery_time_steps=(
            sum(recovery_times) / len(recovery_times) if recovery_times else None
        ),
        total_retries=sum(item.retry_count for item in results),
        total_route_changes=sum(item.route_changes for item in results),
        duplicate_suppressions=sum(item.duplicate_suppressions for item in results),
    )


def _snapshot(
    message_id: str,
    current_node: str,
    completed: list[str],
    trace: list[RelayHopTrace],
    first_failure: int | None,
    retries: int,
    route_changes: int,
    last_route: tuple[str, ...] | None,
    last_step: int,
    topology: NetworkTopology,
    registry: FederationRegistry,
) -> RecoveryCheckpoint:
    return RecoveryCheckpoint(
        message_id, current_node, tuple(completed), tuple(trace), first_failure,
        retries, route_changes, last_route, last_step, registry.domains,
        registry.agreements,
        tuple((link.left, link.right, link.available) for link in topology.links),
    )


def _apply_event(
    topology: NetworkTopology,
    registry: FederationRegistry,
    event: FederationFailureEvent,
) -> FederationRegistry:
    if event.event_type in {"domain_down", "domain_up"}:
        enabled = event.event_type == "domain_up"
        if event.target not in {domain.domain_id for domain in registry.domains}:
            raise KeyError(f"unknown event domain: {event.target}")
        return replace(
            registry,
            domains=tuple(
                replace(domain, enabled=enabled) if domain.domain_id == event.target else domain
                for domain in registry.domains
            ),
        )

    if event.event_type in {"peering_withdraw", "peering_restore"}:
        agreement = registry.agreement(event.target, event.peer or "")
        if agreement is None:
            raise KeyError(f"unknown peering agreement: {event.target} <-> {event.peer}")
        enabled = event.event_type == "peering_restore"
        return replace(
            registry,
            agreements=tuple(
                replace(item, enabled=enabled)
                if item.domain_pair == agreement.domain_pair else item
                for item in registry.agreements
            ),
        )

    topology.set_link_available(
        event.target, event.peer or "", event.event_type == "link_up"
    )
    return registry


def run_federation_recovery(
    topology: NetworkTopology,
    registry: FederationRegistry,
    message: FederatedMessage,
    events: tuple[FederationFailureEvent, ...] = (),
    seen_message_ids: frozenset[str] = frozenset(),
    checkpoint: RecoveryCheckpoint | None = None,
    max_step: int | None = None,
) -> FederationRecoveryResult:
    """Advance a message one hop per tick, retaining completed-hop checkpoints.

    Events are applied before forwarding at their scheduled step. A paused run
    returns a checkpoint that can be resumed with the same topology/registry
    inputs; the checkpoint's saved state is authoritative. Expiry is exclusive.
    """
    if not isinstance(events, tuple) or any(
        not isinstance(item, FederationFailureEvent) for item in events
    ):
        raise TypeError("events must be a tuple of FederationFailureEvent values")
    if tuple(sorted(events, key=lambda item: item.step)) != events:
        raise ValueError("events must be ordered by non-decreasing step")
    if not isinstance(seen_message_ids, frozenset):
        raise TypeError("seen_message_ids must be a frozenset")
    if any(not isinstance(item, str) or not item.strip() for item in seen_message_ids):
        raise ValueError("seen_message_ids must contain non-empty strings")
    if max_step is not None and (
        isinstance(max_step, bool) or not isinstance(max_step, int) or max_step < 0
    ):
        raise ValueError("max_step must be a non-negative integer")

    active_topology = topology.copy()
    if checkpoint is None:
        active_registry = registry
        current_node = message.source
        completed = [message.source]
        trace: list[RelayHopTrace] = []
        first_failure = None
        retries = 0
        route_changes = 0
        last_route = None
        last_step = message.created_step - 1
    else:
        if checkpoint.message_id != message.message_id:
            raise ValueError("checkpoint message_id does not match message")
        if checkpoint.current_node not in {node.node_id for node in topology.nodes}:
            raise ValueError("checkpoint current_node is not in topology")
        active_registry = FederationRegistry(checkpoint.domains, checkpoint.agreements)
        for left, right, available in checkpoint.link_states:
            active_topology.set_link_available(left, right, available)
        current_node = checkpoint.current_node
        completed = list(checkpoint.completed_nodes)
        trace = list(checkpoint.hop_trace)
        first_failure = checkpoint.first_failure_step
        retries = checkpoint.retry_count
        route_changes = checkpoint.route_changes
        last_route = checkpoint.last_route
        last_step = checkpoint.last_step

    start_step = max(message.created_step, last_step + 1)
    if max_step is not None and max_step < start_step:
        raise ValueError("max_step cannot precede the checkpoint's next step")
    if events and events[0].step < start_step:
        raise ValueError("resumed events must not precede the checkpoint's next step")

    def build_checkpoint(step: int) -> RecoveryCheckpoint:
        return _snapshot(
            message.message_id, current_node, completed, trace, first_failure,
            retries, route_changes, last_route, step, active_topology, active_registry,
        )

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
        state = build_checkpoint(last_step)
        return result("duplicate", "message ID has already been delivered", None,
                      state, seen_message_ids)
    if current_node == message.destination:
        state = build_checkpoint(last_step)
        return result("delivered", "message was already at its destination", last_step,
                      state, seen_message_ids | {message.message_id})

    stop_step = min(message.expires_at_step, max_step if max_step is not None
                    else message.expires_at_step)
    event_index = 0
    for step in range(start_step, stop_step):
        while event_index < len(events) and events[event_index].step == step:
            active_registry = _apply_event(active_topology, active_registry, events[event_index])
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
        last_route = route[1:]
        completed.append(current_node)
        if current_node == message.destination:
            state = build_checkpoint(step)
            return result(
                "delivered", "message delivered after policy-checked recovery", step,
                state, seen_message_ids | {message.message_id},
            )

    processed_through = stop_step - 1
    state = build_checkpoint(processed_through)
    if stop_step < message.expires_at_step:
        return result("paused", "simulation paused with relay progress checkpointed",
                      None, state, seen_message_ids)
    return result(
        "expired", "message expired before a policy-approved route completed", None,
        state, seen_message_ids,
    )
