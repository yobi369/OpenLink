import json

import pytest

from openlink import BenchmarkConfig, run_benchmark
from openlink.benchmark import (
    benchmark_to_csv,
    benchmark_to_json,
    generate_scenarios,
    generate_topology,
)


def test_seeded_topology_and_scenarios_are_reproducible() -> None:
    config = BenchmarkConfig(node_count=8, extra_link_count=4, scenario_count=6,
                            failures_per_scenario=3, seed=17)
    first = generate_topology(config)
    second = generate_topology(config)
    assert first.nodes == second.nodes
    assert first.links == second.links
    assert generate_scenarios(first, config) == generate_scenarios(second, config)


def test_benchmark_report_is_reproducible_and_has_expected_counts() -> None:
    config = BenchmarkConfig(node_count=8, extra_link_count=4, scenario_count=7,
                            failures_per_scenario=2, seed=91)
    first = run_benchmark(config)
    second = run_benchmark(config)
    assert first == second
    assert first.summary.attempts == 7
    assert 0 <= first.summary.adaptive_deliveries <= 7
    assert 0 <= first.summary.baseline_deliveries <= 7
    assert first.summary.adaptive_delivery_ratio == (
        first.summary.adaptive_deliveries / 7
    )
    assert 0 <= first.route_changes <= first.summary.adaptive_deliveries


def test_benchmark_exports_are_parseable_and_include_each_scenario() -> None:
    report = run_benchmark(BenchmarkConfig(node_count=6, extra_link_count=2,
                                           scenario_count=3, failures_per_scenario=1))
    document = json.loads(benchmark_to_json(report))
    assert document["config"]["scenario_count"] == 3
    assert len(document["scenarios"]) == 3
    rows = benchmark_to_csv(report).splitlines()
    assert rows[0].startswith("scenario_index,")
    assert len(rows) == 4


@pytest.mark.parametrize(
    "kwargs",
    [
        {"node_count": 2},
        {"extra_link_count": -1},
        {"scenario_count": 0},
        {"failures_per_scenario": -1},
        {"node_count": 3, "extra_link_count": 1},
        {"node_count": 3, "failures_per_scenario": 5},
    ],
)
def test_invalid_benchmark_configuration_is_rejected(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        BenchmarkConfig(**kwargs)
