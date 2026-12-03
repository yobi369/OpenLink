"""Run and persist the expanded packet resilience benchmark matrix."""

from __future__ import annotations

import json
import os
import platform
from pathlib import Path

from openlink import (
    PacketBenchmarkConfig,
    __version__,
    packet_benchmark_to_json,
    run_packet_benchmark_sweep,
)


def main() -> None:
    configurations = tuple(
        PacketBenchmarkConfig(
            node_count=size,
            extra_link_count=extra_links,
            topology_family=family,
            message_count=10,
            payload_bytes=1500,
            event_link_count=3,
            mtu_bytes=600,
            queue_capacity=512,
            max_steps=140,
            tick_duration_ms=100,
        )
        for family in ("ring", "hub_spoke", "random_tree")
        for size, extra_links in ((12, 6), (24, 12), (36, 18))
    )
    seeds = tuple(range(20261203, 20261213))
    report = run_packet_benchmark_sweep(configurations, seeds)
    document = {
        "metadata": {
            "benchmark": "openlink-packet-resilience-matrix",
            "schema_version": 2,
            "package_version": __version__,
            "git_commit": os.environ.get("GITHUB_SHA", "local-unpinned"),
            "python_version": platform.python_version(),
            "seed_policy": "10 fixed, unique seeds shared by every configuration",
            "trial_count": len(configurations) * len(seeds),
            "paired_strategy_runs": len(configurations) * len(seeds) * 2,
            "scope": "synthetic discrete-time simulation; not real-network validation",
        },
        "results": json.loads(packet_benchmark_to_json(report)),
    }
    output = Path("artifacts/packet-resilience-benchmark.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"Wrote {output}: {document['metadata']['trial_count']} paired trials")


if __name__ == "__main__":
    main()
