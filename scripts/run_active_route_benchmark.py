"""Run a repeated-seed active-route outage stress matrix."""
from __future__ import annotations

import json
import platform
from pathlib import Path

from openlink.active_route_experiment import (
    ActiveRouteConfig, active_route_report_to_json, run_active_route_sweep,
)

SEEDS = tuple(range(20261204, 20261214))
CONFIGS = tuple(
    ActiveRouteConfig(
        topology_family=family, node_count=size,
        extra_link_count=extras, message_count=4, payload_bytes=900,
        outage_start_step=1, outage_end_step=25, max_steps=60,
    )
    for family in ("ring", "hub_spoke", "random_tree")
    for size, extras in ((12, 6), (24, 12), (36, 18))
)

def main() -> None:
    records = []
    for config in CONFIGS:
        report = run_active_route_sweep(config, SEEDS)
        records.append(json.loads(active_route_report_to_json(report)))
    output = {
        "package_version": "0.8.0",
        "python_version": platform.python_version(),
        "seed_policy": "10 fixed seeds shared by every configuration",
        "configuration_count": len(CONFIGS),
        "attempted_trials": sum(item["summary"]["attempted_trials"] for item in records),
        "eligible_trials": sum(item["summary"]["eligible_trials"] for item in records),
        "scope": "synthetic discrete-time simulation; no real network traffic",
        "results": records,
    }
    path = Path("artifacts/active-route-outage-benchmark.json")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(output, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({
        "configurations": output["configuration_count"],
        "attempted_trials": output["attempted_trials"],
        "eligible_trials": output["eligible_trials"],
        "output": str(path),
    }, indent=2))

if __name__ == "__main__":
    main()
