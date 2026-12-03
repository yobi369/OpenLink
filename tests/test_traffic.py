import pytest

from openlink import (
    Link, Message, NetworkTopology, Node, TrafficConfig, run_traffic_workload,
)


def traffic_topology() -> NetworkTopology:
    topology = NetworkTopology()
    for node_id in ("a", "b", "c"):
        topology.add_node(Node(node_id, "domain-1"))
    topology.add_link(Link("a", "b", 2, 8))
    topology.add_link(Link("b", "c", 2, 8))
    return topology


def test_message_is_forwarded_one_hop_per_tick() -> None:
    report = run_traffic_workload(
        traffic_topology(), (Message("m1", "a", "c", b"payload"),),
        TrafficConfig(tick_duration_ms=1000, max_steps=4),
    )
    result = report.results[0]
    assert result.status == "delivered"
    assert result.hops == 2
    assert result.delivered_step == 2
    assert report.delivered == 1


def test_shared_link_budget_serializes_competing_messages() -> None:
    messages = (
        Message("m1", "a", "b", b"x" * 600),
        Message("m2", "a", "b", b"y" * 600),
    )
    report = run_traffic_workload(
        traffic_topology(), messages,
        TrafficConfig(tick_duration_ms=1, queue_capacity=4, max_steps=3),
    )
    assert [item.status for item in report.results] == ["delivered", "delivered"]
    assert [item.delivered_step for item in report.results] == [1, 2]
    assert report.results[1].queue_wait_steps == 1


def test_source_queue_capacity_rejects_excess_messages() -> None:
    messages = tuple(Message(f"m{i}", "a", "b", b"x") for i in range(3))
    report = run_traffic_workload(
        traffic_topology(), messages,
        TrafficConfig(queue_capacity=2, max_steps=2),
    )
    assert report.rejected == 1
    assert report.results[2].status == "rejected"


def test_unavailable_route_is_retried_until_step_limit() -> None:
    topology = traffic_topology()
    topology.set_link_available("a", "b", False)
    report = run_traffic_workload(
        topology, (Message("m1", "a", "c", b"x"),),
        TrafficConfig(max_steps=3),
    )
    assert report.expired == 1
    assert report.results[0].status == "expired"
    assert report.results[0].queue_wait_steps == 3


def test_duplicate_ids_and_unknown_endpoints_are_rejected() -> None:
    duplicate = Message("same", "a", "b", b"x")
    with pytest.raises(ValueError, match="unique"):
        run_traffic_workload(traffic_topology(), (duplicate, duplicate))
    with pytest.raises(KeyError, match="unknown endpoint"):
        run_traffic_workload(
            traffic_topology(), (Message("bad", "missing", "b", b"x"),)
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"tick_duration_ms": 0},
        {"queue_capacity": 0},
        {"max_steps": 0},
    ],
)
def test_invalid_traffic_config_is_rejected(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        TrafficConfig(**kwargs)
