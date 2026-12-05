#!/usr/bin/env python3
"""
Bulk-load the generated CSV into all five stores and measure write throughput.

The loader is deliberately separate from the query benchmark: write throughput
and read latency are different experiments with different bottlenecks.

Usage
-----
    python load_data.py --db all \
        --accounts-file ../task2-5dbs/generated_data/accounts.csv \
        --transactions-file ../task2-5dbs/generated_data/transactions.csv \
        --output results/write_throughput.json

    # Load only PostgreSQL, truncating existing tables first
    python load_data.py --db postgres --truncate

The CSV schema is documented in task2-5dbs/generate_data.py.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Sequence, Tuple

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
    from cassandra.concurrent import execute_concurrent_with_args
except Exception:  # ImportError, or DependencyException on Python >= 3.12/3.13
    Cluster = None
    execute_concurrent_with_args = None

try:
    from opensearchpy import OpenSearch, helpers
except ImportError:  # pragma: no cover
    OpenSearch = None
    helpers = None

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None


# ---------------------------------------------------------------------------
# CSV helpers
# ---------------------------------------------------------------------------

ACCOUNT_COLUMNS = [
    "account_id", "customer_id", "account_type", "currency", "status",
    "opening_date", "sharia_compliant", "metadata",
]

TXN_COLUMNS = [
    "txn_id", "account_id", "customer_id", "amount", "currency", "txn_type",
    "description", "timestamp", "merchant", "balance_after",
    "reference_txn_id", "contract_id", "entry_type", "posting_date",
    "sharia_metadata",
]


def rows(path: Path, limit: int = 0) -> Iterator[Dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for index, row in enumerate(reader):
            if limit and index >= limit:
                break
            yield row


def count_rows(path: Path, limit: int = 0) -> int:
    # Fast line count minus the header; good enough for progress messages.
    with path.open("rb") as handle:
        total = sum(1 for _ in handle) - 1
    return min(total, limit) if limit else max(0, total)


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------

def load_postgres(accounts: Path, transactions: Path, limit: int, truncate: bool) -> Dict[str, Any]:
    if psycopg2 is None:
        raise RuntimeError("psycopg2 is not installed")
    conn = psycopg2.connect(
        host=env("POSTGRES_HOST", "localhost"),
        port=env_int("POSTGRES_PORT", 5432),
        dbname=env("POSTGRES_DB", "islamic_bank"),
        user=env("POSTGRES_USER", "bench"),
        password=env("POSTGRES_PASSWORD", "bench"),
        connect_timeout=10,
    )
    conn.autocommit = True
    result: Dict[str, Any] = {"db": "PostgreSQL", "status": "ok"}
    try:
        with conn.cursor() as cur:
            if truncate:
                cur.execute("TRUNCATE core.transactions, core.accounts CASCADE")
            cur.execute("SET statement_timeout = '0'")

            start = time.perf_counter()
            with accounts.open("r", encoding="utf-8", newline="") as handle:
                cur.copy_expert(
                    "COPY core.accounts (account_id, customer_id, account_type, "
                    "currency, status, opening_date, sharia_compliant, metadata) "
                    "FROM STDIN WITH (FORMAT csv, HEADER true)",
                    handle,
                )
            account_s = time.perf_counter() - start

            start = time.perf_counter()
            with transactions.open("r", encoding="utf-8", newline="") as handle:
                if limit:
                    # COPY cannot stop at a row count, so stream a bounded CSV.
                    reader = csv.reader(handle)
                    header = next(reader)
                    buffer = io.StringIO()
                    writer = csv.writer(buffer)
                    writer.writerow(header)
                    for index, row in enumerate(reader):
                        if index >= limit:
                            break
                        writer.writerow(row)
                    buffer.seek(0)
                    cur.copy_expert(
                        "COPY core.transactions (txn_id, account_id, customer_id, "
                        "amount, currency, txn_type, description, timestamp, merchant, "
                        "balance_after, reference_txn_id, contract_id, entry_type, "
                        "posting_date, sharia_metadata) "
                        "FROM STDIN WITH (FORMAT csv, HEADER true)",
                        buffer,
                    )
                else:
                    cur.copy_expert(
                        "COPY core.transactions (txn_id, account_id, customer_id, "
                        "amount, currency, txn_type, description, timestamp, merchant, "
                        "balance_after, reference_txn_id, contract_id, entry_type, "
                        "posting_date, sharia_metadata) "
                        "FROM STDIN WITH (FORMAT csv, HEADER true)",
                        handle,
                    )
            txn_s = time.perf_counter() - start
            cur.execute("ANALYZE core.accounts")
            cur.execute("ANALYZE core.transactions")

        account_rows = count_rows(accounts)
        txn_rows = min(count_rows(transactions), limit) if limit else count_rows(transactions)
        result.update({
            "accounts": account_rows,
            "accounts_seconds": round(account_s, 3),
            "accounts_rows_per_sec": round(account_rows / account_s, 1) if account_s else None,
            "transactions": txn_rows,
            "transactions_seconds": round(txn_s, 3),
            "transactions_rows_per_sec": round(txn_rows / txn_s, 1) if txn_s else None,
            "method": "COPY FROM STDIN (CSV)",
        })
    except Exception as exc:
        result.update({"status": "error", "error": f"{type(exc).__name__}: {exc}"})
        raise
    finally:
        conn.close()
    return result


# ---------------------------------------------------------------------------
# ClickHouse (HTTP interface = fastest CSV load)
# ---------------------------------------------------------------------------

def _clickhouse_http(query: str, data: bytes | None = None) -> None:
    if requests is None:
        raise RuntimeError("requests is not installed")
    url = f"http://{env('CLICKHOUSE_HOST', 'localhost')}:{env_int('CLICKHOUSE_HTTP_PORT', 8123)}/"
    params = {"query": query}
    response = requests.post(
        url, params=params, data=data, timeout=600,
        auth=(env("CLICKHOUSE_USER", "default"), env("CLICKHOUSE_PASSWORD", "")),
    )
    if response.status_code >= 300:
        raise RuntimeError(f"ClickHouse HTTP {response.status_code}: {response.text[:500]}")


def load_clickhouse(accounts: Path, transactions: Path, limit: int, truncate: bool) -> Dict[str, Any]:
    result: Dict[str, Any] = {"db": "ClickHouse", "status": "ok"}
    try:
        if truncate:
            _clickhouse_http("TRUNCATE TABLE islamic_bank.transactions")
            _clickhouse_http("TRUNCATE TABLE islamic_bank.accounts")
            _clickhouse_http("TRUNCATE TABLE islamic_bank.mv_monthly_totals")

        start = time.perf_counter()
        _clickhouse_http(
            "INSERT INTO islamic_bank.accounts "
            "(account_id, customer_id, account_type, currency, status, opening_date, "
            "sharia_compliant, metadata) FORMAT CSVWithNames",
            accounts.read_bytes(),
        )
        account_s = time.perf_counter() - start

        if limit:
            # Build a bounded CSV in memory. For 10M rows use limit=0.
            reader = csv.reader(transactions.open("r", encoding="utf-8", newline=""))
            header = next(reader)
            buffer = io.StringIO()
            writer = csv.writer(buffer)
            writer.writerow(header)
            for index, row in enumerate(reader):
                if index >= limit:
                    break
                writer.writerow(row)
            payload = buffer.getvalue().encode("utf-8")
        else:
            payload = transactions.read_bytes()

        start = time.perf_counter()
        _clickhouse_http(
            "INSERT INTO islamic_bank.transactions "
            "(txn_id, account_id, customer_id, amount, currency, txn_type, description, "
            "timestamp, merchant, balance_after, reference_txn_id, contract_id, "
            "entry_type, posting_date, sharia_metadata) FORMAT CSVWithNames",
            payload,
        )
        txn_s = time.perf_counter() - start

        account_rows = count_rows(accounts)
        txn_rows = min(count_rows(transactions), limit) if limit else count_rows(transactions)
        result.update({
            "accounts": account_rows,
            "accounts_seconds": round(account_s, 3),
            "accounts_rows_per_sec": round(account_rows / account_s, 1) if account_s else None,
            "transactions": txn_rows,
            "transactions_seconds": round(txn_s, 3),
            "transactions_rows_per_sec": round(txn_rows / txn_s, 1) if txn_s else None,
            "method": "HTTP INSERT ... FORMAT CSVWithNames",
        })
    except Exception as exc:
        result.update({"status": "error", "error": f"{type(exc).__name__}: {exc}"})
        raise
    return result


# ---------------------------------------------------------------------------
# ScyllaDB
# ---------------------------------------------------------------------------

SCYLLA_TABLES = [
    """
    CREATE TABLE IF NOT EXISTS accounts (
        account_id       text PRIMARY KEY,
        customer_id      text,
        account_type     text,
        currency         text,
        status           text,
        opening_date     date,
        sharia_compliant boolean,
        metadata         text
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS transactions (
        account_id       text,
        timestamp        timestamp,
        txn_id           text,
        customer_id      text,
        amount           decimal,
        currency         text,
        txn_type         text,
        description      text,
        merchant         text,
        balance_after    decimal,
        reference_txn_id text,
        contract_id      text,
        entry_type       text,
        posting_date     timestamp,
        sharia_metadata  text,
        PRIMARY KEY ((account_id), timestamp, txn_id)
    ) WITH CLUSTERING ORDER BY (timestamp DESC, txn_id ASC)
    """
]


def ensure_scylla_schema() -> Any:
    """Create the keyspace/tables if they do not exist and return a session."""
    cluster = Cluster(
        [env("SCYLLA_HOST", "localhost")],
        port=env_int("SCYLLA_PORT", 9042),
        connect_timeout=20,
        control_connection_timeout=20,
    )
    session = cluster.connect()
    session.default_timeout = 120
    keyspace = env("SCYLLA_KEYSPACE", "islamic_bank")
    session.execute(
        "CREATE KEYSPACE IF NOT EXISTS "
        f"{keyspace} WITH replication = "
        "{'class': 'SimpleStrategy', 'replication_factor': 1}"
    )
    session.set_keyspace(keyspace)
    for statement in SCYLLA_TABLES:
        session.execute(statement)
    return cluster, session


def load_scylla(accounts: Path, transactions: Path, limit: int, truncate: bool) -> Dict[str, Any]:
    if Cluster is None:
        raise RuntimeError("cassandra-driver is not installed")
    result: Dict[str, Any] = {"db": "ScyllaDB", "status": "ok"}
    cluster, session = ensure_scylla_schema()
    try:
        if truncate:
            session.execute("TRUNCATE transactions")
            session.execute("TRUNCATE accounts")

        account_stmt = session.prepare(
            "INSERT INTO accounts (account_id, customer_id, account_type, currency, "
            "status, opening_date, sharia_compliant, metadata) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        )
        txn_stmt = session.prepare(
            "INSERT INTO transactions (account_id, timestamp, txn_id, customer_id, amount, "
            "currency, txn_type, description, merchant, balance_after, reference_txn_id, "
            "contract_id, entry_type, posting_date, sharia_metadata) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )

        start = time.perf_counter()
        account_rows = 0
        params = []
        for row in rows(accounts):
            params.append((
                row["account_id"], row["customer_id"], row["account_type"],
                row["currency"], row["status"], datetime.strptime(row["opening_date"], "%Y-%m-%d").date(),
                row["sharia_compliant"].lower() == "true", row["metadata"],
            ))
            if len(params) >= 200:
                execute_concurrent_with_args(session, account_stmt, params, concurrency=32)
                account_rows += len(params)
                params = []
        if params:
            execute_concurrent_with_args(session, account_stmt, params, concurrency=32)
            account_rows += len(params)
        account_s = time.perf_counter() - start

        start = time.perf_counter()
        txn_rows = 0
        params = []
        for row in rows(transactions, limit):
            params.append((
                row["account_id"],
                datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S"),
                row["txn_id"], row["customer_id"], Decimal(row["amount"]),
                row["currency"], row["txn_type"], row["description"], row["merchant"],
                Decimal(row["balance_after"]), row["reference_txn_id"],
                row["contract_id"], row["entry_type"],
                datetime.strptime(row["posting_date"], "%Y-%m-%d %H:%M:%S"),
                row["sharia_metadata"],
            ))
            if len(params) >= 200:
                execute_concurrent_with_args(session, txn_stmt, params, concurrency=64)
                txn_rows += len(params)
                params = []
                if txn_rows % 10000 == 0:
                    print(f"    ScyllaDB: {txn_rows:,} transactions ...", flush=True)
        if params:
            execute_concurrent_with_args(session, txn_stmt, params, concurrency=64)
            txn_rows += len(params)
        txn_s = time.perf_counter() - start

        result.update({
            "accounts": account_rows,
            "accounts_seconds": round(account_s, 3),
            "accounts_rows_per_sec": round(account_rows / account_s, 1) if account_s else None,
            "transactions": txn_rows,
            "transactions_seconds": round(txn_s, 3),
            "transactions_rows_per_sec": round(txn_rows / txn_s, 1) if txn_s else None,
            "method": "Prepared INSERT + execute_concurrent_with_args",
        })
    except Exception as exc:
        result.update({"status": "error", "error": f"{type(exc).__name__}: {exc}"})
        raise
    finally:
        cluster.shutdown()
    return result


# ---------------------------------------------------------------------------
# OpenSearch
# ---------------------------------------------------------------------------

def load_opensearch(accounts: Path, transactions: Path, limit: int, truncate: bool) -> Dict[str, Any]:
    if OpenSearch is None:
        raise RuntimeError("opensearch-py is not installed")
    client = OpenSearch(
        hosts=[{"host": env("OPENSEARCH_HOST", "localhost"),
                "port": env_int("OPENSEARCH_PORT", 9200)}],
        use_ssl=False, verify_certs=False, ssl_show_warn=False,
        timeout=120, max_retries=3, retry_on_timeout=True,
        http_compress=True,
    )
    index = env("OPENSEARCH_INDEX", "transactions")
    account_index = env("OPENSEARCH_ACCOUNT_INDEX", "accounts")
    result: Dict[str, Any] = {"db": "OpenSearch", "status": "ok"}
    try:
        for name in (index, account_index):
            if not client.indices.exists(index=name):
                raise RuntimeError(
                    f"index '{name}' does not exist; run task2-5dbs/init_opensearch.py first"
                )
        if truncate:
            for name in (index, account_index):
                client.delete_by_query(
                    index=name,
                    body={"query": {"match_all": {}}},
                    refresh=True,
                    conflicts="proceed",
                    request_timeout=120,
                )
        for name in (index, account_index):
            client.indices.put_settings(
                index=name,
                body={"index": {"refresh_interval": "-1"}},
            )

        start = time.perf_counter()
        account_actions = (
            {"_index": account_index, "_id": row["account_id"], "_source": row}
            for row in rows(accounts)
        )
        account_rows, account_errors = helpers.bulk(
            client, account_actions, chunk_size=2000, request_timeout=120,
            raise_on_error=False, stats_only=False,
        )
        account_s = time.perf_counter() - start

        start = time.perf_counter()

        def actions() -> Iterator[Dict[str, Any]]:
            for row in rows(transactions, limit):
                document = dict(row)
                document["amount"] = float(row["amount"])
                document["balance_after"] = float(row["balance_after"])
                document["sharia_metadata"] = json.loads(row["sharia_metadata"] or "{}")
                document["timestamp"] = row["timestamp"].replace(" ", "T") + "Z"
                document["posting_date"] = row["posting_date"].replace(" ", "T") + "Z"
                yield {"_index": index, "_id": row["txn_id"], "_source": document}

        txn_rows, txn_errors = helpers.bulk(
            client, actions(), chunk_size=2000, request_timeout=300,
            raise_on_error=False, stats_only=False,
        )
        txn_s = time.perf_counter() - start

        client.indices.refresh(index=f"{index},{account_index}")
        for name in (index, account_index):
            client.indices.put_settings(
                index=name,
                body={"index": {"refresh_interval": "30s"}},
            )

        result.update({
            "accounts": account_rows,
            "accounts_seconds": round(account_s, 3),
            "accounts_rows_per_sec": round(account_rows / account_s, 1) if account_s else None,
            "transactions": txn_rows,
            "transactions_seconds": round(txn_s, 3),
            "transactions_rows_per_sec": round(txn_rows / txn_s, 1) if txn_s else None,
            "method": "_bulk API with refresh_interval=-1",
            "bulk_errors": {
                "accounts": len(account_errors) if isinstance(account_errors, list) else account_errors,
                "transactions": len(txn_errors) if isinstance(txn_errors, list) else txn_errors,
            },
        })
    except Exception as exc:
        result.update({"status": "error", "error": f"{type(exc).__name__}: {exc}"})
        raise
    finally:
        client.close()
    return result


# ---------------------------------------------------------------------------
# Redis
# ---------------------------------------------------------------------------

def load_redis(accounts: Path, transactions: Path, limit: int, truncate: bool) -> Dict[str, Any]:
    if redis is None:
        raise RuntimeError("redis-py is not installed")
    client = redis.Redis(
        host=env("REDIS_HOST", "localhost"),
        port=env_int("REDIS_PORT", 6379),
        db=env_int("REDIS_DB", 0),
        decode_responses=True,
        socket_timeout=120,
    )
    result: Dict[str, Any] = {"db": "Redis", "status": "ok"}
    try:
        if truncate:
            client.flushdb()

        start = time.perf_counter()
        account_rows = 0
        pipe = client.pipeline(transaction=False)
        for row in rows(accounts):
            pipe.hset(
                f"balance:{row['account_id']}",
                mapping={
                    "current_balance": "0",
                    "customer_id": row["customer_id"],
                    "currency": row["currency"],
                },
            )
            account_rows += 1
            if account_rows % 5000 == 0:
                pipe.execute()
                pipe = client.pipeline(transaction=False)
        pipe.execute()
        account_s = time.perf_counter() - start

        start = time.perf_counter()
        txn_rows = 0
        ops = 0
        pipe = client.pipeline(transaction=False)
        for row in rows(transactions, limit):
            # The Redis data model is a cache, not a row store: keep the last
            # 50 transactions per account and one global feed for fallbacks.
            member = json.dumps({
                "txn_id": row["txn_id"],
                "amount": float(row["amount"]),
                "txn_type": row["txn_type"],
                "description": row["description"],
                "timestamp": row["timestamp"],
            }, separators=(",", ":"))
            score = int(datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
                        .replace(tzinfo=None).timestamp() * 1000)
            pipe.zadd(f"txns:{row['account_id']}", {member: score})
            pipe.zremrangebyrank(f"txns:{row['account_id']}", 0, -51)
            pipe.zadd("txns:all", {member: score})
            # Keep the balance hash consistent with the latest transaction.
            pipe.hset(
                f"balance:{row['account_id']}",
                mapping={"current_balance": row["balance_after"]},
            )
            txn_rows += 1
            ops += 4
            if txn_rows % 5000 == 0:
                pipe.execute()
                pipe = client.pipeline(transaction=False)
                if txn_rows % 50000 == 0:
                    print(f"    Redis: {txn_rows:,} transactions ...", flush=True)
        pipe.execute()
        txn_s = time.perf_counter() - start

        result.update({
            "accounts": account_rows,
            "accounts_seconds": round(account_s, 3),
            "accounts_rows_per_sec": round(account_rows / account_s, 1) if account_s else None,
            "transactions": txn_rows,
            "transactions_seconds": round(txn_s, 3),
            "transactions_rows_per_sec": round(txn_rows / txn_s, 1) if txn_s else None,
            "redis_ops": ops,
            "redis_ops_per_sec": round(ops / txn_s, 1) if txn_s else None,
            "method": "pipeline: ZADD + ZREMRANGEBYRANK + HSET (last 50/account + global feed)",
            "note": "Redis stores a serving projection, not all 10M rows; use --redis-limit.",
        })
    except Exception as exc:
        result.update({"status": "error", "error": f"{type(exc).__name__}: {exc}"})
        raise
    finally:
        client.close()
    return result


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

LOADERS = {
    "postgres": load_postgres,
    "clickhouse": load_clickhouse,
    "scylla": load_scylla,
    "opensearch": load_opensearch,
    "redis": load_redis,
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Bulk-load the benchmark dataset.")
    parser.add_argument("--db", default="all",
                        choices=[*LOADERS.keys(), "all"],
                        help="store to load (default: all)")
    parser.add_argument("--accounts-file", type=Path,
                        default=Path("../task2-5dbs/generated_data/accounts.csv"))
    parser.add_argument("--transactions-file", type=Path,
                        default=Path("../task2-5dbs/generated_data/transactions.csv"))
    parser.add_argument("--limit", type=int, default=0,
                        help="transactions to load (0 = all)")
    parser.add_argument("--redis-limit", type=int, default=1_000_000,
                        help="transactions to project into Redis (0 = all)")
    parser.add_argument("--truncate", action="store_true",
                        help="truncate/delete existing data first")
    parser.add_argument("--output", type=Path,
                        default=Path("results/write_throughput.json"))
    args = parser.parse_args()

    if not args.accounts_file.exists():
        print(f"accounts file not found: {args.accounts_file}")
        return 2
    if not args.transactions_file.exists():
        print(f"transactions file not found: {args.transactions_file}")
        return 2

    selected = list(LOADERS) if args.db == "all" else [args.db]
    results: List[Dict[str, Any]] = []
    for name in selected:
        loader = LOADERS[name]
        limit = args.redis_limit if name == "redis" else args.limit
        print("\n" + "=" * 72)
        print(f"LOADING {name.upper()}  (limit={limit or 'all'})")
        print("=" * 72)
        started = time.perf_counter()
        try:
            result = loader(
                args.accounts_file,
                args.transactions_file,
                limit,
                args.truncate,
            )
        except Exception as exc:
            result = {
                "db": name,
                "status": "error",
                "error": f"{type(exc).__name__}: {exc}",
            }
            print(f"  FAILED: {result['error']}")
        result["wall_seconds"] = round(time.perf_counter() - started, 3)
        results.append(result)
        if result.get("status") == "ok":
            print(f"  accounts: {result.get('accounts_rows_per_sec')} rows/s")
            print(f"  transactions: {result.get('transactions_rows_per_sec')} rows/s")
            if result.get("redis_ops_per_sec"):
                print(f"  redis ops: {result.get('redis_ops_per_sec')} ops/s")

    output = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "accounts_file": str(args.accounts_file),
        "transactions_file": str(args.transactions_file),
        "limit": args.limit,
        "redis_limit": args.redis_limit,
        "results": results,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(f"\nWrite-throughput results written to {args.output}")
    return 0 if all(r.get("status") == "ok" for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
