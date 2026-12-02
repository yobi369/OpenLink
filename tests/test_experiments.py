import pytest

from openlink import (
    FailureScenario,
    Link,
    Message,
    NetworkTopology,
    Node,
    run_experiment,
    run_experiments,
)


def topology_fixture() -> NetworkTopology:
    topology = NetworkTopology()
    for node_id in ("a", "b", "c", "d", "e"):
        topology.add_node(Node(node_id, "domain-1" if node_id != "e" else "domain-2"))
    topology.add_link(Link("a", "b", 2, 100))
    topology.add_link(Link("b", "d", 2, 100))
    topology.add_link(Link("a", "c", 3, 80))
    topology.add_link(Link("c", "d", 3, 80))
    topology.add_link(Link("d", "e", 1, 50))
    return topology


def test_adaptive_route_recovers_after_primary_link_failure() -> None:
    topology = topology_fixture()
    message = Message("exp-1", "a", "d", b"payload")
    result = run_experiment(topology, message, FailureScenario(failed_links=(("b", "d"),)))

    assert result.baseline_route == ("a", "b", "d")
    assert result.baseline_delivered is False
    assert result.adaptive_delivery.delivered is True
    assert result.adaptive_delivery.route is not None
    assert result.adaptive_delivery.route.nodes == ("a", "c", "d")
    assert result.recovery_steps == 1


def test_node_failure_disables_all_incident_paths() -> None:
    topology = topology_fixture()
    message = Message("exp-2", "a", "e", b"payload")
    result = run_experiment(topology, message, FailureScenario(failed_nodes=("d",)))
    assert result.adaptive_delivery.delivered is False
    assert result.baseline_delivered is False
    assert result.recovery_steps is None


def test_multiple_failures_can_remove_all_routes() -> None:
    topology = topology_fixture()
    message = Message("exp-3", "a", "d", b"payload")
    scenario = FailureScenario(failed_links=(("a", "b"), ("a", "c")))
    result = run_experiment(topology, message, scenario)
    assert result.adaptive_delivery.delivered is False
    assert result.baseline_delivered is False


def test_experiment_does_not_mutate_original_topology() -> None:
    topology = topology_fixture()
    message = Message("exp-4", "a", "d", b"payload")
    run_experiment(topology, message, FailureScenario(failed_links=(("b", "d"),)))
    assert topology.shortest_latency_route("a", "d").nodes == ("a", "b", "d")


def test_unknown_failed_node_is_rejected() -> None:
    with pytest.raises(KeyError, match="unknown failed node"):
        run_experiment(topology_fixture(), Message("exp-5", "a", "d", b"x"), FailureScenario(failed_nodes=("missing",)))


def test_batch_summary_is_reproducible_and_compares_baseline() -> None:
    topology = topology_fixture()
    message = Message("exp-6", "a", "d", b"payload")
    scenarios = (
        FailureScenario(),
        FailureScenario(failed_links=(("b", "d"),)),
        FailureScenario(failed_links=(("a", "b"), ("a", "c"))),
    )
    results, summary = run_experiments(topology, message, scenarios)
    assert len(results) == 3
    assert summary.attempts == 3
    assert summary.adaptive_deliveries == 2
    assert summary.baseline_deliveries == 1
    assert summary.adaptive_delivery_ratio == pytest.approx(2 / 3)
    assert summary.baseline_delivery_ratio == pytest.approx(1 / 3)
    assert summary.recovered_deliveries == 1


def test_batch_rejects_empty_scenario_list() -> None:
    with pytest.raises(ValueError, match="at least one"):
        run_experiments(topology_fixture(), Message("exp-7", "a", "d", b"x"), ())
