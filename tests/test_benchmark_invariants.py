from openlink import BenchmarkConfig
from openlink.benchmark import generate_scenarios, generate_topology


def test_generated_topology_is_connected_and_has_configured_edge_count() -> None:
    config = BenchmarkConfig(node_count=7, extra_link_count=5, scenario_count=4,
                             failures_per_scenario=2, seed=33)
    topology = generate_topology(config)
    assert len(topology.nodes) == 7
    assert len(topology.links) == 12
    for node in topology.nodes:
        if node.node_id != "node-000":
            topology.shortest_latency_route("node-000", node.node_id)


def test_fault_scenarios_never_fail_message_endpoints() -> None:
    config = BenchmarkConfig(node_count=8, extra_link_count=3, scenario_count=20,
                             failures_per_scenario=4, seed=71)
    topology = generate_topology(config)
    scenarios = generate_scenarios(topology, config)
    endpoints = {"node-000", "node-007"}
    assert all(not endpoints.intersection(scenario.failed_nodes) for scenario in scenarios)
    assert all(
        len(scenario.failed_links) + len(scenario.failed_nodes) == 4
        for scenario in scenarios
    )
