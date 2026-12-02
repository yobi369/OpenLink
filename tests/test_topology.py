import pytest

from openlink import Link, Message, NetworkTopology, Node, NoRouteError, deliver_message


def sample_topology() -> NetworkTopology:
    topology = NetworkTopology()
    for node_id, domain in [
        ("a", "east"),
        ("b", "east"),
        ("c", "west"),
        ("d", "west"),
    ]:
        topology.add_node(Node(node_id=node_id, domain_id=domain))
    topology.add_link(Link("a", "b", latency_ms=5, bandwidth_mbps=100))
    topology.add_link(Link("b", "d", latency_ms=5, bandwidth_mbps=100))
    topology.add_link(Link("a", "c", latency_ms=8, bandwidth_mbps=50))
    topology.add_link(Link("c", "d", latency_ms=8, bandwidth_mbps=50))
    return topology


def test_selects_minimum_latency_route() -> None:
    route = sample_topology().shortest_latency_route("a", "d")
    assert route.nodes == ("a", "b", "d")
    assert route.estimated_latency_ms == 10


def test_recomputes_route_after_link_failure() -> None:
    topology = sample_topology()
    topology.set_link_available("b", "d", False)
    route = topology.shortest_latency_route("a", "d")
    assert route.nodes == ("a", "c", "d")
    assert route.estimated_latency_ms == 16


def test_reports_no_route_when_all_paths_are_unavailable() -> None:
    topology = sample_topology()
    topology.set_link_available("b", "d", False)
    topology.set_link_available("c", "d", False)
    with pytest.raises(NoRouteError):
        topology.shortest_latency_route("a", "d")


def test_message_delivery_uses_current_topology() -> None:
    topology = sample_topology()
    message = Message("m-1", "a", "d", b"research payload")
    first = deliver_message(topology, message)
    assert first.delivered is True
    assert first.route is not None
    assert first.route.nodes == ("a", "b", "d")

    topology.set_link_available("b", "d", False)
    second = deliver_message(topology, message)
    assert second.delivered is True
    assert second.route is not None
    assert second.route.nodes == ("a", "c", "d")


def test_rejects_links_to_unknown_nodes() -> None:
    topology = NetworkTopology()
    topology.add_node(Node("a", "domain-a"))
    with pytest.raises(ValueError, match="endpoints"):
        topology.add_link(Link("a", "missing", 1, 10))


def test_rejects_non_positive_link_metrics() -> None:
    with pytest.raises(ValueError, match="latency"):
        Link("a", "b", latency_ms=0, bandwidth_mbps=10)


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), float("-inf")])
def test_rejects_non_finite_link_metrics(invalid: float) -> None:
    with pytest.raises(ValueError, match="finite"):
        Link("a", "b", latency_ms=invalid, bandwidth_mbps=10)
    with pytest.raises(ValueError, match="finite"):
        Link("a", "b", latency_ms=1, bandwidth_mbps=invalid)
