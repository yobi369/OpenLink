import pytest

from openlink import Link, Message, NetworkTopology, Node
from openlink.dynamic import (
    LinkEvent, PacketConfig, run_packet_workload, run_strategy_comparison,
)


def resilient_topology() -> NetworkTopology:
    topology = NetworkTopology()
    for node in ("a", "b", "c", "d"):
        topology.add_node(Node(node, "domain"))
    topology.add_link(Link("a", "b", 1, 8))
    topology.add_link(Link("b", "d", 1, 8))
    topology.add_link(Link("a", "c", 3, 8))
    topology.add_link(Link("c", "d", 3, 8))
    return topology


def test_packetization_reassembles_large_message() -> None:
    report = run_packet_workload(
        resilient_topology(),
        (Message("large", "a", "d", b"x" * 1400),),
        config=PacketConfig(mtu_bytes=520, header_bytes=20, max_steps=8),
    )
    result = report.results[0]
    assert result.status == "delivered"
    assert result.packets_total == 3
    assert result.packets_delivered == 3
    assert result.bytes_transmitted == 2 * (1400 + 3 * 20)
    assert report.total_bytes_transmitted == result.bytes_transmitted


def test_link_outage_pauses_packet_and_resumes_after_recovery() -> None:
    events = (
        LinkEvent(2, "a", "b", available=False),
        LinkEvent(3, "a", "b", available=True),
    )
    report = run_packet_workload(
        resilient_topology(), (Message("m", "a", "b", b"x" * 1000),),
        events, PacketConfig(mtu_bytes=1020, header_bytes=20, tick_duration_ms=1, max_steps=6), strategy="fixed",
    )
    result = report.results[0]
    assert result.status == "delivered"
    assert result.recovery_steps == 1
    assert result.bytes_transmitted == 1020
    assert result.packets_delivered == 1



def test_bandwidth_degradation_and_restoration_preserve_packet_offset() -> None:
    events = (
        LinkEvent(2, "a", "b", bandwidth_mbps=0.008),
        LinkEvent(4, "a", "b", bandwidth_mbps=8),
    )
    report = run_packet_workload(
        resilient_topology(), (Message("m", "a", "b", b"x" * 1500),),
        events, PacketConfig(mtu_bytes=1520, header_bytes=20, tick_duration_ms=1,
                             max_steps=8), strategy="fixed",
    )
    result = report.results[0]
    assert result.status == "delivered"
    assert result.bytes_transmitted == 1520
    assert report.link_events_applied == 2


def test_loss_triggers_timeout_and_retransmission() -> None:
    events = (
        LinkEvent(1, "a", "b", loss_probability=1.0),
        LinkEvent(3, "a", "b", loss_probability=0.0),
    )
    report = run_packet_workload(
        resilient_topology(), (Message("m", "a", "b", b"payload"),),
        events, PacketConfig(retransmission_timeout_steps=2, max_retries=2, max_steps=8), strategy="fixed",
    )
    result = report.results[0]
    assert result.status == "delivered"
    assert result.retransmissions == 1
    assert report.retransmission_bytes > 0


def test_adaptive_route_recovers_while_fixed_route_waits_for_failed_link() -> None:
    events = (
        LinkEvent(1, "a", "b", available=False),
        LinkEvent(5, "a", "b", available=True),
    )
    adaptive, fixed = run_strategy_comparison(
        resilient_topology(), (Message("m", "a", "d", b"data"),),
        events, PacketConfig(max_steps=12),
    )
    assert adaptive.results[0].status == "delivered"
    assert fixed.results[0].status == "delivered"
    assert adaptive.results[0].delivered_step < fixed.results[0].delivered_step


def test_seeded_packet_loss_is_reproducible() -> None:
    events = (LinkEvent(1, "a", "b", loss_probability=0.5),)
    args = (
        resilient_topology(), (Message("m", "a", "b", b"x" * 1200),),
        events, PacketConfig(seed=41, max_steps=20),
    )
    assert run_packet_workload(*args) == run_packet_workload(*args)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"mtu_bytes": 20, "header_bytes": 20},
        {"max_retries": -1},
        {"retransmission_timeout_steps": 0},
    ],
)
def test_invalid_packet_config_is_rejected(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        PacketConfig(**kwargs)



def test_delivery_rate_includes_rejected_messages_in_denominator() -> None:
    report = run_packet_workload(
        resilient_topology(),
        (Message("accepted", "a", "b", b"x"), Message("rejected", "a", "b", b"y")),
        config=PacketConfig(queue_capacity=1, max_steps=4),
    )
    assert report.delivered == 1
    assert report.rejected == 1
    assert report.delivery_rate == 0.5


def test_event_for_unknown_link_is_rejected() -> None:
    with pytest.raises(KeyError, match="unknown link"):
        run_packet_workload(
            resilient_topology(), (Message("m", "a", "d", b"x"),),
            (LinkEvent(1, "a", "d", available=False),),
        )
