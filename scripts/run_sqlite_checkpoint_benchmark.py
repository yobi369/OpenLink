"""Reproducible local SQLite checkpoint-store scale benchmark."""
from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path
from time import perf_counter_ns
from dataclasses import replace

from openlink.recovery import run_federation_recovery
from openlink.storage import SQLiteCheckpointStore
from test_fixtures import make_message, make_registry, make_topology


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, round((len(ordered) - 1) * fraction)))
    return ordered[index]


def main() -> None:
    output = Path("artifacts/sqlite-checkpoint-stress.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    base = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=1,
    ).checkpoint
    records = []
    for count in (100, 1_000, 5_000):
        database = Path(f"/tmp/openlink-checkpoints-{count}.sqlite3")
        database.unlink(missing_ok=True)
        save_ms: list[float] = []
        load_ms: list[float] = []
        with SQLiteCheckpointStore(database) as store:
            for index in range(count):
                checkpoint = replace(base, message_id=f"stress-{count}-{index:06d}")
                started = perf_counter_ns()
                store.save(checkpoint, expected_version=None, event_cursor=index % 17)
                save_ms.append((perf_counter_ns() - started) / 1_000_000)
            for index in range(count):
                started = perf_counter_ns()
                state = store.load(f"stress-{count}-{index:06d}")
                load_ms.append((perf_counter_ns() - started) / 1_000_000)
                if state is None or state.version != 1:
                    raise RuntimeError(f"checkpoint verification failed at {index}")
        records.append({
            "records": count,
            "database_bytes": database.stat().st_size,
            "save_ms_p50": statistics.median(save_ms),
            "save_ms_p95": percentile(save_ms, 0.95),
            "load_ms_p50": statistics.median(load_ms),
            "load_ms_p95": percentile(load_ms, 0.95),
        })
        database.unlink(missing_ok=True)
    report = {
        "schema_version": 1,
        "method": "single-process SQLite save/load microbenchmark",
        "python": sys.version,
        "sqlite": __import__("sqlite3").sqlite_version,
        "records": records,
        "limitations": [
            "CI-host measurements are environment-specific, not production capacity claims",
            "single-host SQLite only; no distributed consensus or replicated durability",
            "does not simulate physical power loss or external side-effect atomicity",
        ],
    }
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
