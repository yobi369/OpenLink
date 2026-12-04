import pytest

from openlink.federation import (
    FederationDomain,
    FederationRegistry,
    PeeringAgreement,
    select_federated_route,
)
from openlink.models import Link, Node
from openlink.topology import NetworkTopology


def make_topology():
    topology = NetworkTopology()
    for node_id, domain_id in (
        ("a1", "alpha"),
        ("a2", "alpha"),
        ("b1", "beta"),
        ("c1", "gamma"),
    ):
        topology.add_node(Node(node_id, domain_id))
    topology.add_link(Link("a1", "a2", 1, 10))
    topology.add_link(Link("a2", "b1", 2, 10))
    topology.add_link(Link("a1", "c1", 1, 10))
    topology.add_link(Link("c1", "b1", 20, 10))
    return topology


def make_registry(*agreements):
    return FederationRegistry(
        domains=(
            FederationDomain("alpha", "operator-a"),
            FederationDomain("beta", "operator-b"),
            FederationDomain("gamma", "operator-c"),
        ),
        agreements=agreements,
    )


def test_same_domain_route_needs_no_peering_agreement():
    topology = make_topology()
    decision = select_federated_route(
        topology, "a1", "a2", make_registry(), 100
    )
    assert decision.authorized
    assert decision.route.nodes == ("a1", "a2")
    assert decision.crossed_domain_pairs == ()


def test_bilateral_approval_allows_cross_domain_route():
    topology = make_topology()
    registry = make_registry(
        PeeringAgreement("alpha", "beta", True, True)
    )
    decision = select_federated_route(topology, "a1", "b1", registry, 100)
    assert decision.authorized
    assert decision.route.nodes == ("a1", "a2", "b1")
    assert decision.crossed_domain_pairs == (("alpha", "beta"),)


@pytest.mark.parametrize(
    ("approved_a", "approved_b"),
    [(False, True), (True, False), (False, False)],
)
def test_unilateral_or_missing_approval_blocks_cross_domain_link(
    approved_a, approved_b
):
    topology = make_topology()
    registry = make_registry(
        PeeringAgreement("alpha", "beta", approved_a, approved_b)
    )
    decision = select_federated_route(topology, "a1", "b1", registry, 100)
    assert not decision.authorized
    assert decision.route is None
    assert "no route satisfies" in decision.reason


def test_route_selection_uses_permitted_alternate_path():
    topology = make_topology()
    registry = make_registry(
        PeeringAgreement("alpha", "gamma", True, True, max_message_bytes=500),
        PeeringAgreement("gamma", "beta", True, True, max_message_bytes=500),
    )
    decision = select_federated_route(topology, "a1", "b1", registry, 100)
    assert decision.authorized
    assert decision.route.nodes == ("a1", "c1", "b1")
    assert decision.route.estimated_latency_ms == 21


def test_message_size_limits_are_enforced_at_domain_and_peering_boundaries():
    topology = make_topology()
    registry = make_registry(
        PeeringAgreement("alpha", "beta", True, True, max_message_bytes=99)
    )
    decision = select_federated_route(topology, "a1", "b1", registry, 100)
    assert not decision.authorized


def test_disabled_domain_cannot_participate():
    topology = make_topology()
    registry = FederationRegistry(
        domains=(
            FederationDomain("alpha", "operator-a"),
            FederationDomain("beta", "operator-b", enabled=False),
            FederationDomain("gamma", "operator-c"),
        ),
        agreements=(PeeringAgreement("alpha", "beta", True, True),),
    )
    decision = select_federated_route(topology, "a1", "b1", registry, 1)
    assert not decision.authorized
    assert decision.reason == "source or destination domain is disabled"


def test_registry_rejects_duplicate_domains_and_duplicate_peerings():
    domain = FederationDomain("alpha", "operator-a")
    with pytest.raises(ValueError, match="unique"):
        FederationRegistry((domain, domain), ())
    agreement = PeeringAgreement("alpha", "beta", True, True)
    with pytest.raises(ValueError, match="only one"):
        FederationRegistry(
            (domain, FederationDomain("beta", "operator-b")),
            (agreement, agreement),
        )


def test_registry_rejects_agreements_for_unknown_domains():
    with pytest.raises(ValueError, match="registered"):
        FederationRegistry(
            (FederationDomain("alpha", "operator-a"),),
            (PeeringAgreement("alpha", "missing", True, True),),
        )


@pytest.mark.parametrize("size", [-1, True, 1.5])
def test_invalid_message_sizes_are_rejected(size):
    with pytest.raises(ValueError, match="non-negative integer"):
        select_federated_route(make_topology(), "a1", "b1", make_registry(), size)


def test_unknown_node_domain_is_rejected():
    topology = NetworkTopology()
    topology.add_node(Node("orphan", "unregistered"))
    topology.add_node(Node("target", "alpha"))
    with pytest.raises(KeyError, match="unregistered domain"):
        select_federated_route(topology, "orphan", "target", make_registry(), 1)
