#!/usr/bin/env python3
"""Merge the measured result files into a single, report-friendly JSON.

The source files are deliberately kept separate because they were produced in
separate runs (PostgreSQL/Redis/OpenSearch together, ClickHouse separately)
and because mixing them silently would hide environment differences. This
script only merges; it does not invent missing measurements.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
PATTERNS = ["point", "range", "aggregation", "fulltext"]
STORE_ORDER = ["PostgreSQL", "Redis", "ScyllaDB", "ClickHouse", "OpenSearch"]

READ_FILES = [
    RESULTS / "benchmark_3stores.json",
    RESULTS / "benchmark_clickhouse.json",
]
WRITE_FILES = [
    RESULTS / "write_pg.json",
    RESULTS / "write_redis.json",
    RESULTS / "write_clickhouse.json",
    RESULTS / "write_opensearch.json",
]

SCYLLA_NOTE = (
    "ScyllaDB could not be started on the 4 GB Windows host (no Docker, "
    "insufficient WSL2 memory, cassandra-driver incompatible with Python 3.13). "
    "The loader and schema are included; the value is intentionally absent."
)


def load(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise SystemExit(f"Missing result file: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> int:
    read_results: list[dict[str, Any]] = []
    sources: list[str] = []
    dataset = None

    for path in READ_FILES:
        payload = load(path)
        sources.append(path.name)
        dataset = dataset or payload.get("meta", {}).get("dataset")
        read_results.extend(payload["results"])

    measured = {result["db"] for result in read_results}
    for pattern in PATTERNS:
        if "ScyllaDB" not in measured:
            read_results.append(
                {
                    "db": "ScyllaDB",
                    "pattern": pattern,
                    "status": "not-measured",
                    "p50_ms": None,
                    "p95_ms": None,
                    "p99_ms": None,
                    "qps": None,
                    "errors": None,
                    "note": SCYLLA_NOTE,
                }
            )

    read_results.sort(
        key=lambda row: (STORE_ORDER.index(row["db"]), PATTERNS.index(row["pattern"]))
    )

    write_results: list[dict[str, Any]] = []
    for path in WRITE_FILES:
        payload = load(path)
        sources.append(path.name)
        write_results.extend(payload["results"])

    write_results.append(
        {
            "db": "ScyllaDB",
            "status": "not-measured",
            "accounts": None,
            "transactions": None,
            "accounts_rows_per_sec": None,
            "transactions_rows_per_sec": None,
            "method": "cassandra-driver loader included, server unavailable",
            "note": SCYLLA_NOTE,
        }
    )

    summary: dict[str, Any] = {}
    for pattern in PATTERNS:
        candidates = [
            row
            for row in read_results
            if row["pattern"] == pattern
            and row["status"] == "ok"
            and row.get("p99_ms") is not None
        ]
        fastest_p50 = min(candidates, key=lambda row: row["p50_ms"])
        fastest_p99 = min(candidates, key=lambda row: row["p99_ms"])
        summary[pattern] = {
            "fastest_p50": {"db": fastest_p50["db"], "p50_ms": fastest_p50["p50_ms"]},
            "fastest_p99": {"db": fastest_p99["db"], "p99_ms": fastest_p99["p99_ms"]},
            "measured_stores": [row["db"] for row in candidates],
            "not_measured": [
                row["db"]
                for row in read_results
                if row["pattern"] == pattern and row["status"] != "ok"
            ],
        }

    output = {
        "meta": {
            "label": "lab-final",
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "dataset": dataset
            or {"accounts": 10000, "transactions": 100000, "month": "2024-01-01"},
            "protocol": {
                "warmup_runs": 50,
                "measured_runs": 200,
                "heavy_runs": 5,
                "percentile_method": "nearest-rank",
                "execution": "sequential, single client, localhost",
                "account_sample": 200,
                "text_query": "zakat",
            },
            "environment_notes": [
                "PostgreSQL 16.6, Redis 5.0.14.1 and OpenSearch 2.19.1 ran natively on Windows.",
                "ClickHouse 26.12 ran in WSL2 and was queried over HTTP on port 8123; its latency includes the virtual network and JSON serialisation.",
                "ScyllaDB is not measured; no value is estimated or copied from another machine.",
                "The host has 3.75 GB RAM, four Intel N100 cores and very limited free disk.",
            ],
            "source_files": sources,
        },
        "read_latency": read_results,
        "write_throughput": write_results,
        "summary": summary,
    }

    target = RESULTS / "benchmark_final.json"
    target.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(f"Wrote {target}")
    for pattern, row in summary.items():
        print(
            f"  {pattern:11s} fastest P99: {row['fastest_p99']['db']:10s} "
            f"{row['fastest_p99']['p99_ms']:.3f} ms"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
