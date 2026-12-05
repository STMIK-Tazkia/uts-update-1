#!/usr/bin/env python3
"""
Benchmark four banking access patterns against five storage engines.

Patterns
--------
1. point       : current balance of one account (point lookup)
2. range       : last 50 transactions of one account (partition/range scan)
3. aggregation : count and sum of transactions in one month (OLAP)
4. fulltext    : descriptions containing "zakat" (text search)

Stores
------
PostgreSQL, Redis, ScyllaDB, ClickHouse, OpenSearch.

The benchmark is intentionally explicit about architectural mismatches. A pair
that is not natively supported (for example full-text search on ScyllaDB) is
reported as ``unsupported`` instead of being silently replaced by an in-process
Python filter. Use ``--force-unsupported`` to measure the fallback scan anyway.

Examples
--------
    # Smoke test (the databases must already be running)
    python benchmark.py --warmup 20 --runs 100 --include-heavy --heavy-runs 3

    # Full matrix, JSON output
    python benchmark.py --warmup 50 --runs 300 --include-heavy --heavy-runs 5 \
        --label full --output results/benchmark_full.json

Environment variables (defaults in parentheses)
------------------------------------------------
POSTGRES_HOST (localhost), POSTGRES_PORT (5432), POSTGRES_DB (islamic_bank),
POSTGRES_USER (bench), POSTGRES_PASSWORD (bench)
REDIS_HOST (localhost), REDIS_PORT (6379), REDIS_DB (0)
SCYLLA_HOST (localhost), SCYLLA_PORT (9042), SCYLLA_KEYSPACE (islamic_bank)
CLICKHOUSE_HOST (localhost), CLICKHOUSE_PORT (9000), CLICKHOUSE_DB (islamic_bank)
CLICKHOUSE_USER (default), CLICKHOUSE_PASSWORD ("")
OPENSEARCH_HOST (localhost), OPENSEARCH_PORT (9200), OPENSEARCH_INDEX (transactions)
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import statistics
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# Optional drivers. Missing drivers only disable the corresponding adapter.
# ---------------------------------------------------------------------------

try:
    import psycopg2
except ImportError:  # pragma: no cover
    psycopg2 = None

try:
    import redis
except ImportError:  # pragma: no cover
    redis = None

try:
    from cassandra.cluster import Cluster
except Exception:  # ImportError, or DependencyException on Python >= 3.12/3.13
    Cluster = None

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None

try:
    from opensearchpy import OpenSearch
except ImportError:  # pragma: no cover
    OpenSearch = None


PATTERNS: Tuple[str, ...] = ("point", "range", "aggregation", "fulltext")
PATTERN_LABELS = {
    "point": "Balance per account (point lookup)",
    "range": "Last 50 transactions (range scan)",
    "aggregation": "Monthly transaction totals (aggregation)",
    "fulltext": "Description contains 'zakat' (full-text search)",
}


# ---------------------------------------------------------------------------
# Result data classes
# ---------------------------------------------------------------------------

@dataclass
class BenchmarkResult:
    db: str
    pattern: str
    status: str
    p50_ms: Optional[float] = None
    p95_ms: Optional[float] = None
    p99_ms: Optional[float] = None
    mean_ms: Optional[float] = None
    std_ms: Optional[float] = None
    min_ms: Optional[float] = None
    max_ms: Optional[float] = None
    qps: Optional[float] = None
    warmup_runs: int = 0
    measure_runs: int = 0
    successes: int = 0
    errors: int = 0
    total_time_s: float = 0.0
    note: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class BenchmarkConfig:
    warmup: int = 50
    runs: int = 200
    heavy_runs: int = 3
    include_heavy: bool = False
    force_unsupported: bool = False
    seed: int = 42
    month: str = "2024-01-01"
    text_query: str = "zakat"
    accounts: int = 100_000
    transactions: int = 10_000_000
    label: str = "smoke"
    account_sample_size: int = 200


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def percentile(sorted_values: Sequence[float], p: float) -> float:
    """Nearest-rank percentile (same definition for every store)."""
    if not sorted_values:
        return 0.0
    rank = math.ceil((p / 100.0) * len(sorted_values)) - 1
    rank = max(0, min(rank, len(sorted_values) - 1))
    return float(sorted_values[rank])


def month_bounds(month: str) -> Tuple[datetime, datetime]:
    start = datetime.strptime(month, "%Y-%m-%d")
    if start.month == 12:
        end = start.replace(year=start.year + 1, month=1)
    else:
        end = start.replace(month=start.month + 1)
    return start, end


# ---------------------------------------------------------------------------
# Adapter base
# ---------------------------------------------------------------------------

class BaseAdapter:
    name = "base"
    # Native support for each pattern. A False value is an architectural
    # statement, not a missing implementation.
    supports: Dict[str, bool] = {pattern: True for pattern in PATTERNS}
    heavy: Dict[str, bool] = {pattern: False for pattern in PATTERNS}
    unsupported_reason: Dict[str, str] = {}

    def __init__(self) -> None:
        self.conn: Any = None
        self.connected = False

    def connect(self) -> bool:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    def point(self, account_id: str) -> Any:
        raise NotImplementedError

    def range(self, account_id: str) -> Any:
        raise NotImplementedError

    def aggregation(self, month_start: datetime, month_end: datetime) -> Any:
        raise NotImplementedError

    def fulltext(self, query: str) -> Any:
        raise NotImplementedError

    def query(self, pattern: str, args: Tuple[Any, ...]) -> Any:
        if pattern == "point":
            return self.point(*args)
        if pattern == "range":
            return self.range(*args)
        if pattern == "aggregation":
            return self.aggregation(*args)
        if pattern == "fulltext":
            return self.fulltext(*args)
        raise ValueError(f"unknown pattern: {pattern}")


# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------

class PostgresAdapter(BaseAdapter):
    name = "PostgreSQL"

    def __init__(self) -> None:
        super().__init__()
        self.config = {
            "host": env("POSTGRES_HOST", "localhost"),
            "port": env_int("POSTGRES_PORT", 5432),
            "dbname": env("POSTGRES_DB", "islamic_bank"),
            "user": env("POSTGRES_USER", "bench"),
            "password": env("POSTGRES_PASSWORD", "bench"),
            "connect_timeout": 10,
            "application_name": "islamic-bank-benchmark",
        }

    def connect(self) -> bool:
        if psycopg2 is None:
            print("  ! psycopg2 is not installed")
            return False
        self.conn = psycopg2.connect(**self.config)
        self.conn.autocommit = True
        with self.conn.cursor() as cur:
            cur.execute("SET statement_timeout = '60s'")
        self.connected = True
        return True

    def close(self) -> None:
        if self.conn:
            self.conn.close()
            self.conn = None
            self.connected = False

    def _fetchone(self, sql: str, params: Tuple[Any, ...]) -> Any:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    def _fetchall(self, sql: str, params: Tuple[Any, ...]) -> Any:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def point(self, account_id: str) -> Any:
        return self._fetchone(
            """
            SELECT balance_after, timestamp
            FROM core.transactions
            WHERE account_id = %s
            ORDER BY timestamp DESC
            LIMIT 1
            """,
            (account_id,),
        )

    def range(self, account_id: str) -> Any:
        return self._fetchall(
            """
            SELECT txn_id, amount, txn_type, description, timestamp
            FROM core.transactions
            WHERE account_id = %s
            ORDER BY timestamp DESC
            LIMIT 50
            """,
            (account_id,),
        )

    def aggregation(self, month_start: datetime, month_end: datetime) -> Any:
        return self._fetchone(
            """
            SELECT count(*),
                   coalesce(sum(amount), 0),
                   coalesce(sum(amount) FILTER (WHERE txn_type = 'zakat'), 0)
            FROM core.transactions
            WHERE timestamp >= %s AND timestamp < %s
            """,
            (month_start, month_end),
        )

    def fulltext(self, query: str) -> Any:
        # The GIN index in init-postgres.sql uses the same expression.
        return self._fetchone(
            """
            SELECT count(*)
            FROM core.transactions
            WHERE to_tsvector('simple', coalesce(description, ''))
                  @@ plainto_tsquery('simple', %s)
            """,
            (query,),
        )


# ---------------------------------------------------------------------------
# Redis
# ---------------------------------------------------------------------------

class RedisAdapter(BaseAdapter):
    name = "Redis"
    # Redis has no native aggregation engine or inverted index. The fallback is
    # an O(N) scan and is therefore marked heavy / non-native.
    supports = {"point": True, "range": True, "aggregation": True, "fulltext": True}
    heavy = {"point": False, "range": False, "aggregation": True, "fulltext": True}
    unsupported_reason = {
        "aggregation": "No aggregation engine; scans the txns:all sorted set (O(N)).",
        "fulltext": "No inverted index; scans transaction members (O(N)).",
    }

    def __init__(self) -> None:
        super().__init__()
        self.host = env("REDIS_HOST", "localhost")
        self.port = env_int("REDIS_PORT", 6379)
        self.db = env_int("REDIS_DB", 0)

    def connect(self) -> bool:
        if redis is None:
            print("  ! redis-py is not installed")
            return False
        self.conn = redis.Redis(
            host=self.host, port=self.port, db=self.db,
            decode_responses=True, socket_timeout=60, socket_connect_timeout=10,
        )
        self.conn.ping()
        self.connected = True
        return True

    def close(self) -> None:
        if self.conn:
            self.conn.close()
            self.conn = None
            self.connected = False

    def point(self, account_id: str) -> Any:
        return self.conn.hget(f"balance:{account_id}", "current_balance")

    def range(self, account_id: str) -> Any:
        return self.conn.zrevrange(f"txns:{account_id}", 0, 49, withscores=True)

    def aggregation(self, month_start: datetime, month_end: datetime) -> Any:
        start_ms = int(month_start.timestamp() * 1000)
        end_ms = int(month_end.timestamp() * 1000)
        members = self.conn.zrangebyscore("txns:all", start_ms, end_ms)
        total = 0.0
        zakat = 0.0
        count = 0
        for member in members:
            try:
                row = json.loads(member)
            except (TypeError, ValueError):
                continue
            total += float(row.get("amount", 0))
            if row.get("txn_type") == "zakat":
                zakat += float(row.get("amount", 0))
            count += 1
        return (count, total, zakat)

    def fulltext(self, query: str) -> Any:
        needle = query.lower()
        count = 0
        # txns:all contains the JSON documents loaded by load_data.py.
        for member in self.conn.zscan_iter("txns:all", count=1000):
            # zscan_iter yields (member, score) when withscores default; redis-py
            # returns a tuple. Handle both tuple and flat forms.
            value = member[0] if isinstance(member, tuple) else member
            try:
                row = json.loads(value)
            except (TypeError, ValueError):
                continue
            if needle in str(row.get("description", "")).lower():
                count += 1
        return count


# ---------------------------------------------------------------------------
# ScyllaDB / Cassandra-compatible CQL
# ---------------------------------------------------------------------------

class ScyllaAdapter(BaseAdapter):
    name = "ScyllaDB"
    supports = {"point": True, "range": True, "aggregation": True, "fulltext": False}
    heavy = {"point": False, "range": False, "aggregation": True, "fulltext": True}
    unsupported_reason = {
        "fulltext": "CQL has no full-text index or LIKE operator; a client-side full scan is required.",
        "aggregation": "CQL aggregation requires ALLOW FILTERING over all partitions.",
    }

    def __init__(self) -> None:
        super().__init__()
        self.host = env("SCYLLA_HOST", "localhost")
        self.port = env_int("SCYLLA_PORT", 9042)
        self.keyspace = env("SCYLLA_KEYSPACE", "islamic_bank")
        self.session: Any = None
        self._point_stmt: Any = None
        self._range_stmt: Any = None

    def connect(self) -> bool:
        if Cluster is None:
            print("  ! cassandra-driver is not installed")
            return False
        self.cluster = Cluster(
            [self.host], port=self.port,
            connect_timeout=10, control_connection_timeout=10,
        )
        self.session = self.cluster.connect(self.keyspace)
        self.session.default_timeout = 60
        self._point_stmt = self.session.prepare(
            "SELECT balance_after, timestamp FROM transactions "
            "WHERE account_id = ? ORDER BY timestamp DESC LIMIT 1"
        )
        self._range_stmt = self.session.prepare(
            "SELECT txn_id, amount, txn_type, description, timestamp "
            "FROM transactions WHERE account_id = ? "
            "ORDER BY timestamp DESC LIMIT 50"
        )
        self.connected = True
        return True

    def close(self) -> None:
        if getattr(self, "cluster", None):
            self.cluster.shutdown()
        self.cluster = None
        self.session = None
        self.connected = False

    def point(self, account_id: str) -> Any:
        return self.session.execute(self._point_stmt, (account_id,)).one()

    def range(self, account_id: str) -> Any:
        return self.session.execute(self._range_stmt, (account_id,)).all()

    def aggregation(self, month_start: datetime, month_end: datetime) -> Any:
        # The table is partitioned by account_id; this is a full-cluster scan.
        # Some CQL versions reject aggregation with ALLOW FILTERING, so the
        # fallback performs the same scan on the client and returns the same
        # logical result (count, sum).
        try:
            rows = self.session.execute(
                "SELECT count(*), sum(amount) FROM transactions "
                "WHERE timestamp >= %s AND timestamp < %s ALLOW FILTERING",
                (month_start, month_end),
            )
            return rows.one()
        except Exception:
            count = 0
            total = 0
            for row in self.session.execute("SELECT timestamp, amount FROM transactions"):
                if month_start <= row.timestamp < month_end:
                    count += 1
                    total += row.amount or 0
            return (count, total, 0)

    def fulltext(self, query: str) -> Any:
        # Explicit fallback: read every row and filter in the client. This is
        # the honest cost of full-text search on a wide-column store.
        needle = query.lower()
        count = 0
        for row in self.session.execute("SELECT account_id, description FROM transactions"):
            if needle in (row.description or "").lower():
                count += 1
        return count


# ---------------------------------------------------------------------------
# ClickHouse
# ---------------------------------------------------------------------------

class ClickHouseAdapter(BaseAdapter):
    """ClickHouse over its HTTP interface.

    The native protocol driver hangs against the dev build used in this
    environment, while the HTTP endpoint is stable. Keep-alive is enabled so
    the measured latency reflects the server plus one HTTP round trip, not a
    new TCP/TLS handshake per query. Tables are fully qualified because the
    HTTP endpoint has no per-session default database.
    """

    name = "ClickHouse"

    def __init__(self) -> None:
        super().__init__()
        self.host = env("CLICKHOUSE_HOST", "localhost")
        self.port = env_int("CLICKHOUSE_HTTP_PORT", 8123)
        self.database = env("CLICKHOUSE_DB", "islamic_bank")
        self.user = env("CLICKHOUSE_USER", "default")
        self.password = env("CLICKHOUSE_PASSWORD", "")
        self.session = None
        self.url = f"http://{self.host}:{self.port}/"
        self.has_mv = True

    def _query(self, sql: str) -> Any:
        response = self.session.post(
            self.url,
            params={"query": sql, "default_format": "JSONCompact"},
            auth=(self.user, self.password),
            timeout=120,
        )
        response.raise_for_status()
        return response.json().get("data", [])

    def connect(self) -> bool:
        if requests is None:
            print("  ! requests is not installed")
            return False
        self.session = requests.Session()
        self.session.headers.update({"Connection": "keep-alive"})
        self._query("SELECT 1")
        rows = self._query(
            "SELECT count() FROM system.tables "
            f"WHERE database = '{self.database}' AND name = 'mv_monthly_totals'"
        )
        self.has_mv = bool(rows and rows[0][0])
        self.connected = True
        return True

    def close(self) -> None:
        if self.session:
            self.session.close()
            self.session = None
            self.connected = False

    def point(self, account_id: str) -> Any:
        return self._query(
            "SELECT balance_after, timestamp FROM "
            f"{self.database}.transactions WHERE account_id = '{account_id}' "
            "ORDER BY timestamp DESC LIMIT 1"
        )

    def range(self, account_id: str) -> Any:
        return self._query(
            "SELECT txn_id, amount, txn_type, description, timestamp FROM "
            f"{self.database}.transactions WHERE account_id = '{account_id}' "
            "ORDER BY timestamp DESC LIMIT 50"
        )

    def aggregation(self, month_start: datetime, month_end: datetime) -> Any:
        start = month_start.strftime("%Y-%m-%d %H:%M:%S")
        end = month_end.strftime("%Y-%m-%d %H:%M:%S")
        if self.has_mv:
            return self._query(
                "SELECT sum(txn_count), sum(total_amount), sum(zakat_amount) "
                f"FROM {self.database}.mv_monthly_totals "
                f"WHERE month = toDate('{month_start.date().isoformat()}')"
            )
        return self._query(
            "SELECT count(), sum(amount), sumIf(amount, txn_type = 'zakat') "
            f"FROM {self.database}.transactions "
            f"WHERE timestamp >= '{start}' AND timestamp < '{end}'"
        )

    def fulltext(self, query: str) -> Any:
        # ClickHouse has no inverted index; ILIKE is a column scan.
        needle = query.replace("'", "\\'")
        return self._query(
            "SELECT count() FROM "
            f"{self.database}.transactions WHERE description ILIKE '%{needle}%'"
        )


# ---------------------------------------------------------------------------
# OpenSearch
# ---------------------------------------------------------------------------

class OpenSearchAdapter(BaseAdapter):
    name = "OpenSearch"

    def __init__(self) -> None:
        super().__init__()
        self.host = env("OPENSEARCH_HOST", "localhost")
        self.port = env_int("OPENSEARCH_PORT", 9200)
        self.index = env("OPENSEARCH_INDEX", "transactions")

    def connect(self) -> bool:
        if OpenSearch is None:
            print("  ! opensearch-py is not installed")
            return False
        self.conn = OpenSearch(
            hosts=[{"host": self.host, "port": self.port}],
            use_ssl=False, verify_certs=False, ssl_show_warn=False,
            timeout=60, max_retries=3, retry_on_timeout=True,
            http_compress=True,
        )
        if not self.conn.ping():
            raise ConnectionError("OpenSearch ping failed")
        self.connected = True
        return True

    def close(self) -> None:
        if self.conn:
            self.conn.close()
            self.conn = None
            self.connected = False

    def point(self, account_id: str) -> Any:
        result = self.conn.search(
            index=self.index,
            body={
                "size": 1,
                "query": {"term": {"account_id": account_id}},
                "sort": [{"timestamp": {"order": "desc"}}],
                "_source": ["balance_after", "timestamp"],
            },
        )
        return result["hits"]["hits"]

    def range(self, account_id: str) -> Any:
        result = self.conn.search(
            index=self.index,
            body={
                "size": 50,
                "query": {"term": {"account_id": account_id}},
                "sort": [{"timestamp": {"order": "desc"}}],
                "_source": ["txn_id", "amount", "txn_type", "description", "timestamp"],
            },
        )
        return result["hits"]["hits"]

    def aggregation(self, month_start: datetime, month_end: datetime) -> Any:
        result = self.conn.search(
            index=self.index,
            body={
                "size": 0,
                "track_total_hits": True,
                "query": {
                    "range": {
                        "timestamp": {
                            "gte": month_start.strftime("%Y-%m-%dT00:00:00Z"),
                            "lt": month_end.strftime("%Y-%m-%dT00:00:00Z"),
                        }
                    }
                },
                "aggs": {
                    "total_amount": {"sum": {"field": "amount"}},
                    "zakat_amount": {
                        "filter": {"term": {"txn_type": "zakat"}},
                        "aggs": {"sum": {"sum": {"field": "amount"}}},
                    },
                },
            },
        )
        return result

    def fulltext(self, query: str) -> Any:
        result = self.conn.search(
            index=self.index,
            body={
                "size": 0,
                "track_total_hits": True,
                "query": {
                    "match": {
                        "description": {
                            "query": query,
                            "analyzer": "indonesian",
                        }
                    }
                },
            },
        )
        return result["hits"]["total"]["value"]


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

class BenchmarkRunner:
    def __init__(
        self,
        config: BenchmarkConfig,
        adapters: Dict[str, BaseAdapter],
        account_ids: List[str],
        patterns: Optional[Sequence[str]] = None,
    ) -> None:
        self.config = config
        self.adapters = adapters
        self.account_ids = account_ids
        self.patterns = tuple(patterns or PATTERNS)
        self.random = random.Random(config.seed)
        self.results: List[BenchmarkResult] = []

    def _args_for(self, pattern: str) -> Tuple[Any, ...]:
        if pattern in {"point", "range"}:
            return (self.random.choice(self.account_ids),)
        if pattern == "aggregation":
            return month_bounds(self.config.month)
        if pattern == "fulltext":
            return (self.config.text_query,)
        raise ValueError(pattern)

    def run_one(self, adapter: BaseAdapter, pattern: str) -> BenchmarkResult:
        if not adapter.supports.get(pattern, False) and not self.config.force_unsupported:
            reason = adapter.unsupported_reason.get(pattern, "not supported natively")
            result = BenchmarkResult(
                db=adapter.name, pattern=pattern, status="unsupported",
                note=reason,
            )
            self.results.append(result)
            return result

        is_heavy = adapter.heavy.get(pattern, False)
        if is_heavy and not self.config.include_heavy:
            result = BenchmarkResult(
                db=adapter.name, pattern=pattern, status="skipped-heavy",
                note="Use --include-heavy to measure this O(N) fallback.",
            )
            self.results.append(result)
            return result

        runs = self.config.heavy_runs if is_heavy else self.config.runs
        warmup = min(self.config.warmup, runs)
        args = self._args_for(pattern)
        fn: Callable[..., Any] = adapter.query

        print(f"\n  {adapter.name:<12} {pattern:<12} "
              f"warmup={warmup} runs={runs}"
              + (" [heavy]" if is_heavy else ""))
        for _ in range(warmup):
            try:
                fn(pattern, args)
            except Exception as exc:  # warmup failures are reported later
                print(f"    warmup error: {type(exc).__name__}: {exc}")
                break

        latencies: List[float] = []
        errors = 0
        first_error = ""
        started = time.perf_counter()
        for _ in range(runs):
            t0 = time.perf_counter()
            try:
                fn(pattern, args)
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception as exc:
                errors += 1
                if not first_error:
                    first_error = f"{type(exc).__name__}: {exc}"
        elapsed = time.perf_counter() - started

        latencies.sort()
        successes = len(latencies)
        status = "ok" if successes else "error"
        if errors and successes:
            status = "partial"
        result = BenchmarkResult(
            db=adapter.name,
            pattern=pattern,
            status=status,
            p50_ms=round(percentile(latencies, 50), 3) if successes else None,
            p95_ms=round(percentile(latencies, 95), 3) if successes else None,
            p99_ms=round(percentile(latencies, 99), 3) if successes else None,
            mean_ms=round(statistics.mean(latencies), 3) if successes else None,
            std_ms=round(statistics.stdev(latencies), 3) if successes > 1 else None,
            min_ms=round(min(latencies), 3) if successes else None,
            max_ms=round(max(latencies), 3) if successes else None,
            qps=round(successes / elapsed, 2) if elapsed > 0 else None,
            warmup_runs=warmup,
            measure_runs=runs,
            successes=successes,
            errors=errors,
            total_time_s=round(elapsed, 4),
            note=first_error,
        )
        self.results.append(result)
        if successes:
            print(f"    P50={result.p50_ms:.2f} ms  P99={result.p99_ms:.2f} ms  "
                  f"QPS={result.qps:.0f}  errors={errors}")
        else:
            print(f"    no successful run; first error: {first_error}")
        return result

    def run(self) -> None:
        for adapter in self.adapters.values():
            for pattern in self.patterns:
                self.run_one(adapter, pattern)

    def summary(self) -> str:
        lines = []
        header = f"{'Store':<12} {'Pattern':<12} {'Status':<15} {'P50 ms':>9} {'P99 ms':>9} {'QPS':>9} {'Err':>5}"
        lines.append("=" * len(header))
        lines.append(header)
        lines.append("-" * len(header))
        for r in self.results:
            p50 = f"{r.p50_ms:.2f}" if r.p50_ms is not None else "-"
            p99 = f"{r.p99_ms:.2f}" if r.p99_ms is not None else "-"
            qps = f"{r.qps:.0f}" if r.qps is not None else "-"
            lines.append(
                f"{r.db:<12} {r.pattern:<12} {r.status:<15} "
                f"{p50:>9} {p99:>9} {qps:>9} {r.errors:>5}"
            )
        lines.append("=" * len(header))
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Factory / main
# ---------------------------------------------------------------------------

def build_adapters(selected: Sequence[str]) -> Dict[str, BaseAdapter]:
    definitions: Dict[str, Callable[[], BaseAdapter]] = {
        "postgres": PostgresAdapter,
        "redis": RedisAdapter,
        "scylla": ScyllaAdapter,
        "clickhouse": ClickHouseAdapter,
        "opensearch": OpenSearchAdapter,
    }
    aliases = {
        "postgresql": "postgres", "pg": "postgres",
        "scylladb": "scylla", "ch": "clickhouse", "os": "opensearch",
    }
    adapters: Dict[str, BaseAdapter] = {}
    for key in selected:
        normalized = aliases.get(key.lower(), key.lower())
        if normalized not in definitions:
            raise ValueError(f"unknown database: {key}")
        adapters[normalized] = definitions[normalized]()
    return adapters


def account_ids(count: int, sample_size: int) -> List[str]:
    # The generator creates ACC000001 .. ACC{count:06d}. Using a deterministic
    # sample keeps repeated runs comparable.
    sample_size = max(1, min(sample_size, count))
    rng = random.Random(2024)
    ids = [f"ACC{i:06d}" for i in range(1, count + 1)]
    return rng.sample(ids, sample_size)


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark five stores x four patterns.")
    parser.add_argument("--dbs", nargs="+", default=["all"],
                        help="postgres redis scylla clickhouse opensearch (default: all)")
    parser.add_argument("--patterns", nargs="+", default=["all"],
                        choices=[*PATTERNS, "all"],
                        help="patterns to run (default: all)")
    parser.add_argument("--warmup", type=int, default=50)
    parser.add_argument("--runs", type=int, default=200)
    parser.add_argument("--heavy-runs", type=int, default=3,
                        help="measurement count for O(N) fallback pairs")
    parser.add_argument("--include-heavy", action="store_true",
                        help="also measure O(N) fallbacks (Redis scan, Scylla scan)")
    parser.add_argument("--force-unsupported", action="store_true",
                        help="measure a pair even if the adapter says it is unsupported")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--month", default="2024-01-01")
    parser.add_argument("--text-query", default="zakat")
    parser.add_argument("--accounts", type=int, default=100_000,
                        help="dataset cardinality used in the report metadata")
    parser.add_argument("--transactions", type=int, default=10_000_000,
                        help="dataset cardinality used in the report metadata")
    parser.add_argument("--account-sample", type=int, default=200)
    parser.add_argument("--label", default="smoke",
                        help="label written to the JSON, e.g. smoke or full")
    parser.add_argument("--output", type=Path,
                        default=Path("results/benchmark_results.json"))
    args = parser.parse_args()

    selected = args.dbs
    if "all" in selected:
        selected = ["postgres", "redis", "scylla", "clickhouse", "opensearch"]
    patterns = list(PATTERNS) if "all" in args.patterns else list(args.patterns)

    config = BenchmarkConfig(
        warmup=args.warmup,
        runs=args.runs,
        heavy_runs=args.heavy_runs,
        include_heavy=args.include_heavy,
        force_unsupported=args.force_unsupported,
        seed=args.seed,
        month=args.month,
        text_query=args.text_query,
        accounts=args.accounts,
        transactions=args.transactions,
        label=args.label,
        account_sample_size=args.account_sample,
    )

    print("=" * 78)
    print("ISLAMIC BANK BENCHMARK - 5 STORES x 4 PATTERNS")
    print("=" * 78)
    print(f"Label      : {config.label}")
    print(f"Patterns   : {', '.join(patterns)}")
    print(f"Warmup     : {config.warmup}")
    print(f"Runs       : {config.runs} (heavy: {config.heavy_runs})")
    print(f"Dataset    : {config.accounts:,} accounts / {config.transactions:,} transactions")
    print(f"Month      : {config.month}")
    print(f"Text query : {config.text_query}")

    adapters = build_adapters(selected)
    connected: Dict[str, BaseAdapter] = {}
    for key, adapter in adapters.items():
        try:
            print(f"\nConnecting to {adapter.name} ...", end=" ", flush=True)
            if adapter.connect():
                print("OK")
                connected[key] = adapter
            else:
                print("FAILED")
        except Exception as exc:
            print(f"FAILED ({type(exc).__name__}: {exc})")

    if not connected:
        print("\nNo store connected. Start the compose stack first.")
        return 2

    ids = account_ids(config.accounts, config.account_sample_size)
    runner = BenchmarkRunner(config, connected, ids, patterns=patterns)

    # Keep the requested store order.
    original = runner.adapters
    runner.adapters = {
        key: original[key] for key in adapters if key in original
    }
    runner.run()

    print("\n" + runner.summary())

    output = {
        "meta": {
            "label": config.label,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "dataset": {
                "accounts": config.accounts,
                "transactions": config.transactions,
                "month": config.month,
                "text_query": config.text_query,
            },
            "config": asdict(config),
            "environment": {
                "python": sys.version.split()[0],
                "postgres": env("POSTGRES_HOST", "localhost"),
                "redis": f"{env('REDIS_HOST', 'localhost')}:{env_int('REDIS_PORT', 6379)}",
                "scylla": f"{env('SCYLLA_HOST', 'localhost')}:{env_int('SCYLLA_PORT', 9042)}",
                "clickhouse": f"{env('CLICKHOUSE_HOST', 'localhost')}:{env_int('CLICKHOUSE_HTTP_PORT', 8123)} (HTTP)",
                "opensearch": f"{env('OPENSEARCH_HOST', 'localhost')}:{env_int('OPENSEARCH_PORT', 9200)}",
            },
        },
        "results": [result.to_dict() for result in runner.results],
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(f"\nResults written to {args.output}")

    for adapter in connected.values():
        try:
            adapter.close()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
