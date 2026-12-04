import json

import pytest

from openlink.active_route_experiment import (
    ActiveRouteConfig, active_route_report_to_json, run_active_route_sweep,
    run_active_route_trial,
)


def test_active_route_failure_reroutes_before_fixed_route_recovers() -> None:
    config = ActiveRouteConfig(
        node_count=4, extra_link_count=1, topology_family="ring",
        message_count=1, payload_bytes=100, outage_end_step=8, max_steps=20,
    )
    trial = None
    for seed in range(1, 30):
        candidate = run_active_route_trial(config, seed)
        if candidate.status == "completed":
            trial = candidate
            break
    assert trial is not None
    assert trial.failed_link is not None
    assert trial.initial_route != trial.alternate_route
    assert trial.adaptive is not None and trial.fixed is not None
    assert trial.adaptive.results[0].status == "delivered"
    assert trial.fixed.results[0].status == "delivered"
    assert trial.adaptive.results[0].delivered_step < trial.fixed.results[0].delivered_step


@pytest.mark.parametrize("family", ["ring", "hub_spoke", "random_tree"])
def test_sweep_records_skipped_seeds_and_serializes_raw_outcomes(family: str) -> None:
    config = ActiveRouteConfig(
        node_count=8, extra_link_count=3, topology_family=family,
        message_count=2, payload_bytes=100, outage_end_step=8, max_steps=20,
    )
    report = run_active_route_sweep(config, (11, 22, 33, 44, 55, 66, 77, 88, 99, 111))
    payload = json.loads(active_route_report_to_json(report))
    assert payload["summary"]["attempted_trials"] == 10
    assert len(payload["trials"]) == 10
    assert payload["summary"]["eligible_trials"] >= 0


def test_sweep_rejects_empty_or_duplicate_seeds() -> None:
    config = ActiveRouteConfig()
    with pytest.raises(ValueError, match="non-empty and unique"):
        run_active_route_sweep(config, ())
    with pytest.raises(ValueError, match="non-empty and unique"):
        run_active_route_sweep(config, (1, 1))


def test_outage_must_end_before_simulation_horizon() -> None:
    with pytest.raises(ValueError, match="extend beyond"):
        ActiveRouteConfig(outage_end_step=60, max_steps=60)
