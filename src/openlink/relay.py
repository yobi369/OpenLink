"""Deterministic message relaying across policy-approved federation domains."""
from __future__ import annotations
from dataclasses import dataclass
from .federation import FederationRegistry, select_federated_route
from .models import Route
from .topology import NetworkTopology


@dataclass(frozen=True, slots=True)
class FederatedMessage:
    """Bounded-lifetime message envelope for relay experiments."""
    message_id: str
    source: str
    destination: str
    payload: bytes
    created_step: int
    expires_at_step: int

    def __post_init__(self) -> None:
        if not self.message_id.strip():
            raise ValueError("message_id must not be empty")
        if not self.source.strip() or not self.destination.strip():
            raise ValueError("message endpoints must not be empty")
        if self.source == self.destination:
            raise ValueError("message source and destination must differ")
        if not isinstance(self.payload, bytes):
            raise TypeError("payload must be bytes")
        for name, value in (("created_step", self.created_step), ("expires_at_step", self.expires_at_step)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(f"{name} must be an integer")
            if value < 0:
                raise ValueError(f"{name} must be non-negative")
        if self.expires_at_step <= self.created_step:
            raise ValueError("expires_at_step must be later than created_step")


@dataclass(frozen=True, slots=True)
class RelayHopTrace:
    """Payload-free audit record for one simulated forwarding hop."""
    step: int
    from_node: str
    to_node: str
    from_domain: str
    to_domain: str
    crosses_domain_boundary: bool
    authorized: bool
    reason: str


@dataclass(frozen=True, slots=True)
class DeliveryReceipt:
    """Simulation receipt, not a signed or cryptographic receipt."""
    message_id: str
    source_domain: str
    destination_domain: str
    delivered_step: int
    route: Route


@dataclass(frozen=True, slots=True)
class FederatedRelayResult:
    """Outcome, hop audit, optional receipt, and updated deduplication set."""
    status: str
    delivered: bool
    reason: str
    route: Route | None
    hop_trace: tuple[RelayHopTrace, ...]
    receipt: DeliveryReceipt | None
    seen_message_ids: frozenset[str]


def relay_federated_message(
    topology: NetworkTopology,
    registry: FederationRegistry,
    message: FederatedMessage,
    current_step: int,
    seen_message_ids: frozenset[str] = frozenset(),
) -> FederatedRelayResult:
    """Relay across a policy-approved route; each hop consumes one simulation step.

    Expiry is exclusive: delivery at or after expires_at_step is expired.
    Only successfully delivered IDs are added to the returned deduplication set.
    """
    if isinstance(current_step, bool) or not isinstance(current_step, int):
        raise ValueError("current_step must be an integer")
    if current_step < message.created_step:
        raise ValueError("current_step cannot precede message creation")
    if not isinstance(seen_message_ids, frozenset):
        raise TypeError("seen_message_ids must be a frozenset")
    if any(not isinstance(item, str) or not item.strip() for item in seen_message_ids):
        raise ValueError("seen_message_ids must contain non-empty strings")

    def outcome(status, reason, route=None, trace=(), receipt=None, seen=seen_message_ids):
        return FederatedRelayResult(
            status, status == "delivered", reason, route, trace, receipt, seen
        )

    if message.message_id in seen_message_ids:
        return outcome("duplicate", "message ID has already been delivered")
    if current_step >= message.expires_at_step:
        return outcome("expired", "message expired before relay began")

    decision = select_federated_route(
        topology, message.source, message.destination, registry, len(message.payload)
    )
    if not decision.authorized or decision.route is None:
        return outcome("denied", decision.reason)

    route = decision.route
    nodes = {node.node_id: node for node in topology.nodes}
    trace = []
    for index, (left, right) in enumerate(zip(route.nodes, route.nodes[1:])):
        step = current_step + index
        left_domain = registry.domain(nodes[left].domain_id)
        right_domain = registry.domain(nodes[right].domain_id)
        crosses = left_domain.domain_id != right_domain.domain_id

        if step >= message.expires_at_step:
            return outcome("expired", "message expired before completing the route", route, tuple(trace))
        if not topology.is_route_available((left, right)):
            trace.append(RelayHopTrace(step, left, right, left_domain.domain_id,
                right_domain.domain_id, crosses, False, "link is unavailable at forwarding time"))
            return outcome("denied", "a route link became unavailable before forwarding", route, tuple(trace))
        if not left_domain.enabled or not right_domain.enabled:
            trace.append(RelayHopTrace(step, left, right, left_domain.domain_id,
                right_domain.domain_id, crosses, False, "a participating domain is disabled"))
            return outcome("denied", "a participating domain is disabled", route, tuple(trace))
        if len(message.payload) > min(left_domain.max_message_bytes, right_domain.max_message_bytes):
            trace.append(RelayHopTrace(step, left, right, left_domain.domain_id,
                right_domain.domain_id, crosses, False, "domain message-size policy rejected the payload"))
            return outcome("denied", "domain message-size policy rejected the payload", route, tuple(trace))
        if crosses:
            agreement = registry.agreement(left_domain.domain_id, right_domain.domain_id)
            if (agreement is None or not agreement.enabled or not agreement.approved_by_a
                    or not agreement.approved_by_b or len(message.payload) > agreement.max_message_bytes):
                trace.append(RelayHopTrace(step, left, right, left_domain.domain_id,
                    right_domain.domain_id, True, False, "bilateral peering policy rejected the boundary"))
                return outcome("denied", "bilateral peering policy rejected a route boundary", route, tuple(trace))

        reason = ("intra-domain forwarding permitted" if not crosses
                  else "bilateral peering policy permitted this boundary")
        trace.append(RelayHopTrace(step, left, right, left_domain.domain_id,
            right_domain.domain_id, crosses, True, reason))

    delivered_step = current_step + len(route.nodes) - 1
    if delivered_step >= message.expires_at_step:
        return outcome("expired", "message reached the destination at or after its expiry step",
                       route, tuple(trace))
    receipt = DeliveryReceipt(message.message_id, nodes[message.source].domain_id,
        nodes[message.destination].domain_id, delivered_step, route)
    return outcome("delivered", "message delivered across the policy-approved route",
                   route, tuple(trace), receipt, seen_message_ids | {message.message_id})
