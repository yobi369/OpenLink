import json

import pytest

from openlink.packet_benchmark import (
    PacketBenchmarkConfig,
    generate_packet_events,
    generate_packet_workload,
    packet_benchmark_to_json,
    run_packet_benchmark,
    run_packet_benchmark_sweep,
)
from openlink.benchmark import BenchmarkConfig, generate_topology


def test_packet_workload_and_events_are_seed_reproducible() -> None:
    config = PacketBenchmarkConfig(message_count=3, event_link_count=1)
    topology = generate_topology(BenchmarkConfig(
        node_count=config.node_count, extra_link_count=config.extra_link_count,
        scenario_count=1, failures_per_scenario=0, seed=19,
    ))
    assert generate_packet_workload(config, 19) == generate_packet_workload(config, 19)
    assert generate_packet_events(topology, config, 19) == generate_packet_events(
        topology, config, 19
    )


@pytest.mark.parametrize("family", ["ring", "hub_spoke", "random_tree"])
def test_packet_benchmark_runs_across_topology_families(family: str) -> None:
    config = PacketBenchmarkConfig(
        node_count=8, extra_link_count=2, topology_family=family,
        message_count=3, payload_bytes=300, event_link_count=1, max_steps=30,
    )
    result = run_packet_benchmark(config, 23)
    assert len(result.adaptive.results) == 3
    assert len(result.fixed.results) == 3
    assert 0.0 <= result.adaptive.delivery_rate <= 1.0
    assert 0.0 <= result.fixed.delivery_rate <= 1.0
    assert result.adaptive_advantage == (
        result.adaptive.delivery_rate - result.fixed.delivery_rate
    )


def test_comparison_uses_identical_seeded_workload_counts() -> None:
    config = PacketBenchmarkConfig(message_count=4, payload_bytes=500, event_link_count=2)
    result = run_packet_benchmark(config, 77)
    assert [item.message_id for item in result.adaptive.results] == [
        item.message_id for item in result.fixed.results
    ]
    assert [item.packets_total for item in result.adaptive.results] == [
        item.packets_total for item in result.fixed.results
    ]


def test_sweep_aggregates_repeated_seeds_and_serializes_raw_trials() -> None:
    configs = (
        PacketBenchmarkConfig(node_count=8, extra_link_count=2, message_count=2,
                              payload_bytes=200, event_link_count=1, max_steps=30),
    )
    report = run_packet_benchmark_sweep(configs, (11, 22, 33))
    point = report.points[0]
    assert report.seeds == (11, 22, 33)
    assert len(point.runs) == 3
    assert 0.0 <= point.mean_adaptive_delivery_rate <= 1.0
    assert point.mean_adaptive_retransmission_bytes >= 0
    payload = json.loads(packet_benchmark_to_json(report))
    assert payload["seeds"] == [11, 22, 33]
    assert len(payload["points"][0]["runs"]) == 3


def test_single_seed_standard_deviation_is_zero() -> None:
    report = run_packet_benchmark_sweep(
        (PacketBenchmarkConfig(node_count=6, extra_link_count=1,
                               message_count=1, payload_bytes=100,
                               event_link_count=0, max_steps=20),),
        (5,),
    )
    assert report.points[0].stdev_adaptive_delivery_rate == 0.0
    assert report.points[0].stdev_fixed_delivery_rate == 0.0


@pytest.mark.parametrize("seeds", [(), (1, 1)])
def test_sweep_rejects_empty_or_duplicate_seeds(seeds: tuple[int, ...]) -> None:
    with pytest.raises(ValueError):
        run_packet_benchmark_sweep((PacketBenchmarkConfig(),), seeds)


def test_invalid_event_horizon_is_rejected() -> None:
    with pytest.raises(ValueError, match="event horizon"):
        PacketBenchmarkConfig(event_link_count=2, max_steps=10)
