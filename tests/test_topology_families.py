import pytest

from openlink import BenchmarkConfig
from openlink.benchmark import generate_topology


@pytest.mark.parametrize(
    "family,expected_backbone_edges",
    [
        ("ring", 8),
        ("hub_spoke", 7),
        ("random_tree", 7),
    ],
)
def test_each_topology_family_is_connected_and_reproducible(
    family: str, expected_backbone_edges: int
) -> None:
    config = BenchmarkConfig(
        node_count=8,
        extra_link_count=2,
        scenario_count=5,
        failures_per_scenario=2,
        seed=314159,
        topology_family=family,
    )
    first = generate_topology(config)
    second = generate_topology(config)

    assert first.nodes == second.nodes
    assert first.links == second.links
    assert len(first.nodes) == 8
    assert len(first.links) == expected_backbone_edges + 2
    for node in first.nodes:
        if node.node_id != "node-000":
            first.shortest_latency_route("node-000", node.node_id)


def test_hub_spoke_backbone_uses_first_node_as_central_hub() -> None:
    topology = generate_topology(
        BenchmarkConfig(
            node_count=6,
            extra_link_count=0,
            scenario_count=2,
            topology_family="hub_spoke",
        )
    )
    hub_edges = {
        frozenset((link.left, link.right)) for link in topology.links
    }
    assert len(hub_edges) == 5
    assert all(
        frozenset(("node-000", f"node-{index:03d}")) in hub_edges
        for index in range(1, 6)
    )


@pytest.mark.parametrize("family", ["unknown", "", "mesh"])
def test_unknown_topology_family_is_rejected(family: str) -> None:
    with pytest.raises(ValueError, match="topology_family"):
        BenchmarkConfig(topology_family=family)


def test_topology_family_specific_extra_link_limit_is_enforced() -> None:
    with pytest.raises(ValueError, match="extra_link_count"):
        BenchmarkConfig(node_count=5, extra_link_count=7, topology_family="hub_spoke")


def test_failure_event_limit_uses_selected_backbone_edge_count() -> None:
    # Hub-and-spoke has n-1 backbone links and n-2 eligible node failures.
    # With no extra links, this is the exact number of distinct events.
    config = BenchmarkConfig(
        node_count=5,
        extra_link_count=0,
        scenario_count=2,
        failures_per_scenario=7,
        topology_family="hub_spoke",
    )
    topology = generate_topology(config)
    assert len(topology.links) == 4
    with pytest.raises(ValueError, match="failures_per_scenario"):
        BenchmarkConfig(
            node_count=5,
            extra_link_count=0,
            scenario_count=2,
            failures_per_scenario=8,
            topology_family="hub_spoke",
        )
