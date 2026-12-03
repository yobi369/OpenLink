import json

import pytest

from openlink import BenchmarkConfig, benchmark_sweep_to_json, run_benchmark_sweep


def test_sweep_repeats_each_configuration_across_all_seeds() -> None:
    configurations = (
        BenchmarkConfig(node_count=6, extra_link_count=2, scenario_count=8,
                        failures_per_scenario=1),
        BenchmarkConfig(node_count=9, extra_link_count=5, scenario_count=8,
                        failures_per_scenario=3),
    )
    seeds = (11, 29, 47)
    first = run_benchmark_sweep(configurations, seeds)
    second = run_benchmark_sweep(configurations, seeds)

    assert first == second
    assert first.seeds == seeds
    assert len(first.points) == 2
    for point, config in zip(first.points, configurations):
        assert point.config == config
        assert tuple(run.config.seed for run in point.runs) == seeds
        assert len(point.runs) == len(seeds)
        assert 0.0 <= point.mean_adaptive_delivery_ratio <= 1.0
        assert 0.0 <= point.mean_baseline_delivery_ratio <= 1.0
        assert point.stdev_adaptive_delivery_ratio >= 0.0
        assert point.stdev_baseline_delivery_ratio >= 0.0


def test_sweep_json_preserves_seed_level_and_aggregate_results() -> None:
    report = run_benchmark_sweep(
        (BenchmarkConfig(node_count=6, extra_link_count=1, scenario_count=4),),
        (101, 202),
    )
    document = json.loads(benchmark_sweep_to_json(report))
    assert document["seeds"] == [101, 202]
    assert len(document["points"]) == 1
    point = document["points"][0]
    assert [run["seed"] for run in point["runs"]] == [101, 202]
    assert "mean_adaptive_delivery_ratio" in point["aggregate"]
    assert "stdev_adaptive_delivery_ratio" in point["aggregate"]


def test_single_seed_sweep_reports_zero_between_run_standard_deviation() -> None:
    report = run_benchmark_sweep(
        (BenchmarkConfig(node_count=5, extra_link_count=1, scenario_count=3),),
        (7,),
    )
    point = report.points[0]
    assert point.stdev_adaptive_delivery_ratio == 0.0
    assert point.stdev_baseline_delivery_ratio == 0.0


@pytest.mark.parametrize(
    "configurations,seeds",
    [
        ((), (1,)),
        ((BenchmarkConfig(),), ()),
        ((BenchmarkConfig(),), (1, 1)),
    ],
)
def test_invalid_sweep_inputs_are_rejected(configurations, seeds) -> None:
    with pytest.raises(ValueError):
        run_benchmark_sweep(configurations, seeds)
