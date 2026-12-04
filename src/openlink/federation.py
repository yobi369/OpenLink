"""Policy-constrained routing across independently administered domains.

This module models administrative federation agreements only. It does not
authenticate operators, sign agreements, encrypt messages, or establish
cryptographic peer identity.
"""
from __future__ import annotations

from dataclasses import dataclass

from .topology import NetworkTopology, NoRouteError
from .models import Route


def _positive_limit(name: str, value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")


@dataclass(frozen=True, slots=True)
class FederationDomain:
    """An independently administered domain in the simulation."""

    domain_id: str
    operator_id: str
    enabled: bool = True
    max_message_bytes: int = 1_000_000

    def __post_init__(self) -> None:
        if not self.domain_id.strip():
            raise ValueError("domain_id must not be empty")
        if not self.operator_id.strip():
            raise ValueError("operator_id must not be empty")
        _positive_limit("max_message_bytes", self.max_message_bytes)


@dataclass(frozen=True, slots=True)
class PeeringAgreement:
    """A bilateral administrative permission between two distinct domains."""

    domain_a: str
    domain_b: str
    approved_by_a: bool
    approved_by_b: bool
    enabled: bool = True
    max_message_bytes: int = 1_000_000

    def __post_init__(self) -> None:
        if not self.domain_a.strip() or not self.domain_b.strip():
            raise ValueError("peering domain identifiers must not be empty")
        if self.domain_a == self.domain_b:
            raise ValueError("a peering agreement must join distinct domains")
        if not isinstance(self.approved_by_a, bool) or not isinstance(
            self.approved_by_b, bool
        ):
            raise TypeError("peering approvals must be boolean")
        if not isinstance(self.enabled, bool):
            raise TypeError("enabled must be boolean")
        _positive_limit("max_message_bytes", self.max_message_bytes)

    @property
    def domain_pair(self) -> tuple[str, str]:
        """Return the canonical, order-independent domain pair."""
        return tuple(sorted((self.domain_a, self.domain_b)))


@dataclass(frozen=True, slots=True)
class FederationDecision:
    """Auditable outcome of a policy-constrained route request."""

    authorized: bool
    source_domain: str
    destination_domain: str
    route: Route | None
    reason: str
    crossed_domain_pairs: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class FederationRegistry:
    """Validated domain and bilateral peering policy snapshot."""

    domains: tuple[FederationDomain, ...]
    agreements: tuple[PeeringAgreement, ...]

    def __post_init__(self) -> None:
        domain_ids = [domain.domain_id for domain in self.domains]
        if len(domain_ids) != len(set(domain_ids)):
            raise ValueError("domain identifiers must be unique")
        known = set(domain_ids)
        pairs = [agreement.domain_pair for agreement in self.agreements]
        if len(pairs) != len(set(pairs)):
            raise ValueError("only one peering agreement is allowed per domain pair")
        for agreement in self.agreements:
            if agreement.domain_a not in known or agreement.domain_b not in known:
                raise ValueError("peering agreements must reference registered domains")

    def domain(self, domain_id: str) -> FederationDomain:
        for domain in self.domains:
            if domain.domain_id == domain_id:
                return domain
        raise KeyError(f"unregistered domain: {domain_id}")

    def agreement(
        self, domain_a: str, domain_b: str
    ) -> PeeringAgreement | None:
        pair = tuple(sorted((domain_a, domain_b)))
        return next(
            (item for item in self.agreements if item.domain_pair == pair),
            None,
        )


def select_federated_route(
    topology: NetworkTopology,
    source: str,
    destination: str,
    registry: FederationRegistry,
    message_size_bytes: int,
) -> FederationDecision:
    """Select the lowest-latency route that satisfies every domain boundary.

    Cross-domain links are usable only when an enabled agreement has explicit
    approval from both participating domains. Domain and agreement message
    limits are enforced before route selection. The original topology is not
    mutated; a filtered copy is used for deterministic route calculation.
    """
    if isinstance(message_size_bytes, bool) or not isinstance(
        message_size_bytes, int
    ) or message_size_bytes < 0:
        raise ValueError("message_size_bytes must be a non-negative integer")

    nodes = {node.node_id: node for node in topology.nodes}
    if source not in nodes:
        raise KeyError(f"unknown source node: {source}")
    if destination not in nodes:
        raise KeyError(f"unknown destination node: {destination}")
    if source == destination:
        raise ValueError("source and destination must differ")

    node_domains: dict[str, FederationDomain] = {}
    for node in topology.nodes:
        node_domains[node.node_id] = registry.domain(node.domain_id)

    source_domain = node_domains[source]
    destination_domain = node_domains[destination]

    def denied(reason: str) -> FederationDecision:
        return FederationDecision(
            False, source_domain.domain_id, destination_domain.domain_id,
            None, reason,
        )

    if not source_domain.enabled or not destination_domain.enabled:
        return denied("source or destination domain is disabled")

    filtered = topology.copy()
    for link in topology.links:
        left_domain = node_domains[link.left]
        right_domain = node_domains[link.right]
        permitted = (
            left_domain.enabled
            and right_domain.enabled
            and message_size_bytes <= left_domain.max_message_bytes
            and message_size_bytes <= right_domain.max_message_bytes
        )
        if left_domain.domain_id != right_domain.domain_id:
            agreement = registry.agreement(
                left_domain.domain_id, right_domain.domain_id
            )
            permitted = (
                permitted
                and agreement is not None
                and agreement.enabled
                and agreement.approved_by_a
                and agreement.approved_by_b
                and message_size_bytes <= agreement.max_message_bytes
            )
        if link.available and not permitted:
            filtered.set_link_available(link.left, link.right, False)

    try:
        route = filtered.shortest_latency_route(source, destination)
    except NoRouteError:
        return denied(
            "no route satisfies bilateral peering, domain status, and message-size policies"
        )

    crossed: list[tuple[str, str]] = []
    for left, right in zip(route.nodes, route.nodes[1:]):
        left_id = node_domains[left].domain_id
        right_id = node_domains[right].domain_id
        if left_id != right_id:
            pair = tuple(sorted((left_id, right_id)))
            if pair not in crossed:
                crossed.append(pair)

    return FederationDecision(
        True,
        source_domain.domain_id,
        destination_domain.domain_id,
        route,
        "route satisfies all modeled federation policies",
        tuple(crossed),
    )
