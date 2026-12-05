#!/usr/bin/env python3
"""
Task 3: Benchmark Framework for Four Access Patterns across Five Databases
Patterns:
  1. Balance per account (point lookup)
  2. Last 50 transactions per customer (range scan)
  3. Monthly transaction totals (aggregation)
  4. Description contains "zakat" (full-text search)
"""

import time
import statistics
import json
import argparse
from abc import ABC, abstractmethod
from dataclasses import dataclass, asdict
from typing import List, Dict, Callable, Optional, Any
from datetime import datetime, timedelta
from pathlib import Path
import random

# Database drivers
try:
    import psycopg2
    from psycopg2.pool import SimpleConnectionPool
except ImportError:
    psycopg2 = None

try:
    import redis
except ImportError:
    redis = None

try:
    from cassandra.cluster import Cluster
    from cassandra.query import SimpleStatement
except ImportError:
    Cluster = None

try:
    from clickhouse_driver import Client as CHClient
except ImportError:
    CHClient = None

try:
    from opensearchpy import OpenSearch
except ImportError:
    OpenSearch = None


# ============================================================
# DATA CLASSES
# ============================================================

@dataclass
class BenchmarkResult:
    db: str
    pattern: str
    warmup_runs: int
    measure_runs: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    std_ms: float
    qps: float
    errors: int
    total_time_s: float
    
    def to_dict(self) -> dict:
        return asdict(self)
    
    def __str__(self) -> str:
        return (f"{self.db:<15} {self.pattern:<30} "
                f"P50={self.p50_ms:>7.2f}ms P95={self.p95_ms:>7.2f}ms "
                f"P99={self.p99_ms:>7.2f}ms QPS={self.qps:>8.1f} Err={self.errors}")


@dataclass
class BenchmarkConfig:
    warmup_runs: int = 100
    measure_runs: int = 1000
    account_ids: List[str] = None
    date_range: tuple = None
    
    def __post_init__(self):
        if self.account_ids is None:
            self.account_ids = [f"ACC{str(i).zfill(6)}" for i in range(1, 100001)]
        if self.date_range is None:
            self.date_range = (datetime(2024, 1, 1), datetime(2024, 12, 31))


# ============================================================
# ABSTRACT DATABASE ADAPTER
# ============================================================

class DatabaseAdapter(ABC):
    """Abstract base class for database adapters"""
    
    def __init__(self, name: str, config: Dict[str, Any]):
        self.name = name
        self.config = config
        self.conn = None
    
    @abstractmethod
    def connect(self) -> bool:
        pass
    
    @abstractmethod
    def close(self):
        pass
    
    @abstractmethod
    def point_lookup_balance(self, account_id: str) -> Any:
        """Pattern 1: Get current balance for account"""
        pass
    
    @abstractmethod
    def range_scan_last50(self, account_id: str) -> Any:
        """Pattern 2: Get last 50 transactions for account"""
        pass
    
    @abstractmethod
    def aggregation_monthly(self, month_start: datetime) -> Any:
        """Pattern 3: Monthly transaction totals"""
        pass
    
    @abstractmethod
    def fulltext_zakat(self) -> Any:
        """Pattern 4: Search descriptions containing 'zakat'"""
        pass
    
    def is_connected(self) -> bool:
        return self.conn is not None


# ============================================================
# POSTGRESQL ADAPTER
# ============================================================

class PostgresAdapter(DatabaseAdapter):
    def connect(self) -> bool:
        try:
            self.pool = SimpleConnectionPool(1, 10, **self.config)
            self.conn = self.pool.getconn()
            self.conn.autocommit = True
            print(f"✅ {self.name} connected")
            return True
        except Exception as e:
            print(f"❌ {self.name} connection failed: {e}")
            return False
    
    def close(self):
        if self.conn:
            self.pool.putconn(self.conn)
        if self.pool:
            self.pool.closeall()
    
    def point_lookup_balance(self, account_id: str) -> Any:
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT balance_after FROM core.transactions 
                WHERE account_id = %s ORDER BY timestamp DESC LIMIT 1
            """, (account_id,))
            return cur.fetchone()
    
    def range_scan_last50(self, account_id: str) -> Any:
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT * FROM core.transactions 
                WHERE account_id = %s ORDER BY timestamp DESC LIMIT 50
            """, (account_id,))
            return cur.fetchall()
    
    def aggregation_monthly(self, month_start: datetime) -> Any:
        month_end = month_start + timedelta(days=32)
        month_end = month_end.replace(day=1)
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*), SUM(amount), SUM(amount) FILTER (WHERE txn_type = 'zakat')
                FROM core.transactions 
                WHERE timestamp >= %s AND timestamp < %s
            """, (month_start, month_end))
            return cur.fetchone()
    
    def fulltext_zakat(self) -> Any:
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM core.transactions 
                WHERE to_tsvector('indonesian', description) @@ plainto_tsquery('indonesian', 'zakat')
            """)
            return cur.fetchone()


# ============================================================
# REDIS ADAPTER
# ============================================================

class RedisAdapter(DatabaseAdapter):
    def connect(self) -> bool:
        try:
            self.conn = redis.Redis(**self.config, decode_responses=True)
            self.conn.ping()
            print(f"✅ {self.name} connected")
            return True
        except Exception as e:
            print(f"❌ {self.name} connection failed: {e}")
            return False
    
    def close(self):
        if self.conn:
            self.conn.close()
    
    def point_lookup_balance(self, account_id: str) -> Any:
        # Hash: balance:{account_id} -> current_balance
        return self.conn.hget(f"balance:{account_id}", "current_balance")
    
    def range_scan_last50(self, account_id: str) -> Any:
        # Sorted set: txns:{account_id} with timestamp as score
        results = self.conn.zrevrange(f"txns:{account_id}", 0, 49, withscores=True)
        return results
    
    def aggregation_monthly(self, month_start: datetime) -> Any:
        # UNREASONABLE: No native aggregation - would need Lua script scanning all keys
        # This is intentionally slow to demonstrate unreasonable pair
        month_end = month_start + timedelta(days=32)
        month_end = month_end.replace(day=1)
        start_ts = month_start.timestamp()
        end_ts = month_end.timestamp()
        
        # Simulate by scanning a small subset (in reality this would be ALL keys)
        # This is why Redis is UNREASONABLE for this pattern
        total = 0
        count = 0
        for key in self.conn.scan_iter("txns:*", count=100):
            results = self.conn.zrangebyscore(key, start_ts, end_ts, withscores=True)
            count += len(results)
        return (count, total)
    
    def fulltext_zakat(self) -> Any:
        # UNREASONABLE: No full-text search without RedisSearch module
        # Would need to scan all keys - extremely slow
        count = 0
        for key in self.conn.scan_iter("txns:*", count=100):
            results = self.conn.zrange(key, 0, -1)
            for member in results:
                if 'zakat' in member.lower():
                    count += 1
        return count


# ============================================================
# SCYLLADB ADAPTER
# ============================================================

class ScyllaAdapter(DatabaseAdapter):
    def connect(self) -> bool:
        try:
            self.cluster = Cluster(**self.config)
            self.session = self.cluster.connect()
            self.session.set_keyspace(self.config.get('keyspace', 'islamic_bank'))
            print(f"✅ {self.name} connected")
            return True
        except Exception as e:
            print(f"❌ {self.name} connection failed: {e}")
            return False
    
    def close(self):
        if self.cluster:
            self.cluster.shutdown()
    
    def point_lookup_balance(self, account_id: str) -> Any:
        # Need to query transactions table ordered by timestamp DESC
        stmt = SimpleStatement(
            "SELECT balance_after FROM transactions WHERE account_id = %s ORDER BY timestamp DESC LIMIT 1",
            fetch_size=1
        )
        return self.session.execute(stmt, (account_id,)).one()
    
    def range_scan_last50(self, account_id: str) -> Any:
        stmt = SimpleStatement(
            "SELECT * FROM transactions WHERE account_id = %s ORDER BY timestamp DESC LIMIT 50",
            fetch_size=50
        )
        return self.session.execute(stmt, (account_id,)).all()
    
    def aggregation_monthly(self, month_start: datetime) -> Any:
        month_end = month_start + timedelta(days=32)
        month_end = month_end.replace(day=1)
        stmt = SimpleStatement(
            "SELECT COUNT(*), SUM(amount) FROM transactions WHERE timestamp >= %s AND timestamp < %s ALLOW FILTERING",
            fetch_size=1
        )
        return self.session.execute(stmt, (month_start, month_end)).one()
    
    def fulltext_zakat(self) -> Any:
        # UNREASONABLE: No full-text search in ScyllaDB
        # SASI indexes are deprecated, would need external search
        stmt = SimpleStatement(
            "SELECT COUNT(*) FROM transactions WHERE description LIKE %s ALLOW FILTERING",
            fetch_size=1
        )
        return self.session.execute(stmt, ('%zakat%',)).one()


# ============================================================
# CLICKHOUSE ADAPTER
# ============================================================

class ClickHouseAdapter(DatabaseAdapter):
    def connect(self) -> bool:
        try:
            self.conn = CHClient(**self.config)
            self.conn.execute("SELECT 1")
            print(f"✅ {self.name} connected")
            return True
        except Exception as e:
            print(f"❌ {self.name} connection failed: {e}")
            return False
    
    def close(self):
        if self.conn:
            self.conn.disconnect()
    
    def point_lookup_balance(self, account_id: str) -> Any:
        # UNREASONABLE: ClickHouse is OLAP, point lookups are slow
        # No row-level index, scans parts even with PK
        return self.conn.execute(
            "SELECT balance_after FROM islamic_bank.transactions "
            "WHERE account_id = %(acc)s ORDER BY timestamp DESC LIMIT 1",
            {'acc': account_id}
        )
    
    def range_scan_last50(self, account_id: str) -> Any:
        # Better but still scans parts
        return self.conn.execute(
            "SELECT * FROM islamic_bank.transactions "
            "WHERE account_id = %(acc)s ORDER BY timestamp DESC LIMIT 50",
            {'acc': account_id}
        )
    
    def aggregation_monthly(self, month_start: datetime) -> Any:
        # REASONABLE: This is ClickHouse's sweet spot
        month_end = month_start + timedelta(days=32)
        month_end = month_end.replace(day=1)
        return self.conn.execute(
            "SELECT COUNT(*), SUM(amount), SUM(amount) FILTER (WHERE txn_type = 'zakat') "
            "FROM islamic_bank.transactions "
            "WHERE timestamp >= %(start)s AND timestamp < %(end)s",
            {'start': month_start, 'end': month_end}
        )
    
    def fulltext_zakat(self) -> Any:
        # LIMITED: Only LIKE/ILIKE, no full-text index
        return self.conn.execute(
            "SELECT COUNT() FROM islamic_bank.transactions "
            "WHERE description ILIKE '%zakat%'"
        )


# ============================================================
# OPENSEARCH ADAPTER
# ============================================================

class OpenSearchAdapter(DatabaseAdapter):
    def connect(self) -> bool:
        try:
            self.conn = OpenSearch(**self.config)
            self.conn.info()
            print(f"✅ {self.name} connected")
            return True
        except Exception as e:
            print(f"❌ {self.name} connection failed: {e}")
            return False
    
    def close(self):
        if self.conn:
            self.conn.close()
    
    def point_lookup_balance(self, account_id: str) -> Any:
        # UNREASONABLE: Document store, not optimized for single-row ACID reads
        # Would need to search by account_id and sort by timestamp
        resp = self.conn.search(
            index="transactions",
            body={
                "size": 1,
                "query": {"term": {"account_id": account_id}},
                "sort": [{"timestamp": {"order": "desc"}}],
                "_source": ["balance_after"]
            }
        )
        return resp['hits']['hits']
    
    def range_scan_last50(self, account_id: str) -> Any:
        resp = self.conn.search(
            index="transactions",
            body={
                "size": 50,
                "query": {"term": {"account_id": account_id}},
                "sort": [{"timestamp": {"order": "desc"}}]
            }
        )
        return resp['hits']['hits']
    
    def aggregation_monthly(self, month_start: datetime) -> Any:
        month_end = month_start + timedelta(days=32)
        month_end = month_end.replace(day=1)
        resp = self.conn.search(
            index="transactions",
            body={
                "size": 0,
                "query": {
                    "range": {
                        "timestamp": {
                            "gte": month_start.isoformat(),
                            "lt": month_end.isoformat()
                        }
                    }
                },
                "aggs": {
                    "total_amount": {"sum": {"field": "amount"}},
                    "zakat_amount": {
                        "filter": {"term": {"txn_type": "zakat"}},
                        "aggs": {"sum": {"sum": {"field": "amount"}}}
                    }
                }
            }
        )
        return resp
    
    def fulltext_zakat(self) -> Any:
        # REASONABLE: This is OpenSearch's strength
        resp = self.conn.search(
            index="transactions",
            body={
                "size": 0,
                "query": {
                    "match": {
                        "description": {
                            "query": "zakat",
                            "analyzer": "indonesian"
                        }
                    }
                }
            }
        )
        return resp['hits']['total']['value']


# ============================================================
# BENCHMARK RUNNER
# ============================================================

class BenchmarkRunner:
    def __init__(self, config: BenchmarkConfig):
        self.config = config
        self.adapters: Dict[str, DatabaseAdapter] = {}
        self.results: List[BenchmarkResult] = []
    
    def register_adapter(self, adapter: DatabaseAdapter):
        self.adapters[adapter.name] = adapter
    
    def run_pattern(self, db_name: str, pattern_name: str, fn: Callable, *args) -> BenchmarkResult:
        """Run a single benchmark pattern with warmup and measurement"""
        adapter = self.adapters.get(db_name)
        if not adapter or not adapter.is_connected():
            print(f"⚠️  {db_name} not connected, skipping {pattern_name}")
            return None
        
        print(f"\n🔬 Benchmarking: {db_name} - {pattern_name}")
        print(f"   Warmup: {self.config.warmup_runs} runs, Measure: {self.config.measure_runs} runs")
        
        # Warmup
        print("   Warming up...", end=" ", flush=True)
        warmup_start = time.perf_counter()
        for _ in range(self.config.warmup_runs):
            try:
                fn(*args)
            except Exception:
                pass
        warmup_time = time.perf_counter() - warmup_start
        print(f"done ({warmup_time:.2f}s)")
        
        # Measurement
        print("   Measuring...", end=" ", flush=True)
        latencies = []
        errors = 0
        measure_start = time.perf_counter()
        
        for i in range(self.config.measure_runs):
            t0 = time.perf_counter()
            try:
                fn(*args)
            except Exception as e:
                errors += 1
            latencies.append((time.perf_counter() - t0) * 1000)  # ms
            
            # Progress indicator
            if (i + 1) % 200 == 0:
                print(f"{(i+1)//200}00", end=" ", flush=True)
        
        total_time = time.perf_counter() - measure_start
        print(f"done ({total_time:.2f}s)")
        
        # Statistics
        latencies.sort()
        n = len(latencies)
        
        result = BenchmarkResult(
            db=db_name,
            pattern=pattern_name,
            warmup_runs=self.config.warmup_runs,
            measure_runs=self.config.measure_runs,
            p50_ms=latencies[n // 2] if n > 0 else 0,
            p95_ms=latencies[int(n * 0.95)] if n > 0 else 0,
            p99_ms=latencies[int(n * 0.99)] if n > 0 else 0,
            mean_ms=statistics.mean(latencies) if n > 0 else 0,
            std_ms=statistics.stdev(latencies) if n > 1 else 0,
            qps=(self.config.measure_runs - errors) / total_time if total_time > 0 else 0,
            errors=errors,
            total_time_s=total_time
        )
        
        self.results.append(result)
        print(f"   Result: P50={result.p50_ms:.2f}ms P95={result.p95_ms:.2f}ms "
              f"P99={result.p99_ms:.2f}ms QPS={result.qps:.1f} Errors={result.errors}")
        
        return result
    
    def run_all(self):
        """Run all patterns against all connected databases"""
        # Prepare test parameters
        test_accounts = random.sample(self.config.account_ids, min(100, len(self.config.account_ids)))
        test_month = self.config.date_range[0].replace(day=1)
        
        patterns = {
            'point_lookup_balance': {
                'fn': lambda a: a.point_lookup_balance,
                'args_gen': lambda: (random.choice(test_accounts),)
            },
            'range_scan_last50': {
                'fn': lambda a: a.range_scan_last50,
                'args_gen': lambda: (random.choice(test_accounts),)
            },
            'aggregation_monthly': {
                'fn': lambda a: a.aggregation_monthly,
                'args_gen': lambda: (test_month,)
            },
            'fulltext_zakat': {
                'fn': lambda a: a.fulltext_zakat,
                'args_gen': lambda: ()
            }
        }
        
        for db_name, adapter in self.adapters.items():
            if not adapter.is_connected():
                continue
            
            for pattern_name, pattern_info in patterns.items():
                fn = pattern_info['fn'](adapter)
                args = pattern_info['args_gen']()
                
                # Skip known unreasonable pairs (but still run to measure)
                self.run_pattern(db_name, pattern_name, fn, *args)
    
    def print_summary(self):
        """Print formatted results table"""
        print("\n" + "=" * 100)
        print("BENCHMARK RESULTS SUMMARY")
        print("=" * 100)
        print(f"{'Database':<15} {'Pattern':<30} {'P50 (ms)':>10} {'P95 (ms)':>10} {'P99 (ms)':>10} {'QPS':>10} {'Errors':>6}")
        print("-" * 100)
        
        for r in self.results:
            print(f"{r.db:<15} {r.pattern:<30} {r.p50_ms:>10.2f} {r.p95_ms:>10.2f} {r.p99_ms:>10.2f} {r.qps:>10.1f} {r.errors:>6}")
    
    def flag_unreasonable_pairs(self):
        """Flag and explain unreasonable database-pattern pairs"""
        unreasonable = {
            ('Redis', 'aggregation_monthly'): 
                "Redis has no native aggregation engine. Requires Lua script scanning ALL keys - O(N) with no secondary index. Use Redis + ClickHouse for analytics.",
            ('Redis', 'fulltext_zakat'): 
                "Redis has no full-text search. Requires RedisSearch module (RediSearch) or external Elasticsearch/OpenSearch. Native Redis only does exact key lookup.",
            ('ScyllaDB', 'fulltext_zakat'): 
                "ScyllaDB/Cassandra has no built-in full-text search. SASI indexes are deprecated. Requires external search engine (OpenSearch/Elasticsearch) or Denormalized text indexing.",
            ('ClickHouse', 'point_lookup_balance'): 
                "ClickHouse is OLAP columnar store. Point lookups require scanning data parts even with Primary Key. No row-level index. Use PostgreSQL/Redis for point lookups.",
            ('OpenSearch', 'point_lookup_balance'): 
                "OpenSearch is document-oriented search engine. Single-document lookup by ID is possible but not optimized for ACID point reads. Use PostgreSQL/Redis for balances.",
            ('OpenSearch', 'aggregation_monthly'): 
                "OpenSearch CAN do aggregations but it's slower than ClickHouse for pure analytics. Reasonable for small datasets but not for 10M+ rows with complex aggregations.",
        }
        
        print("\n" + "=" * 100)
        print("⚠️  UNREASONABLE DATABASE-PATTERN PAIRS (Architectural Mismatches)")
        print("=" * 100)
        
        flagged = 0
        for r in self.results:
            key = (r.db, r.pattern)
            if key in unreasonable:
                flagged += 1
                print(f"\n{flagged}. {r.db} + {r.pattern}")
                print(f"   Reason: {unreasonable[key]}")
                print(f"   Measured: P99={r.p99_ms:.1f}ms, QPS={r.qps:.1f}")
        
        if flagged == 0:
            print("No unreasonable pairs detected in current results.")
    
    def export_json(self, filepath: str):
        """Export results to JSON"""
        data = {
            'config': asdict(self.config),
            'results': [r.to_dict() for r in self.results],
            'timestamp': datetime.now().isoformat()
        }
        Path(filepath).write_text(json.dumps(data, indent=2, default=str))
        print(f"\n💾 Results exported to {filepath}")


# ============================================================
# MAIN
# ============================================================

def create_adapters() -> Dict[str, DatabaseAdapter]:
    """Create all database adapters with default configs"""
    adapters = {}
    
    # PostgreSQL
    if psycopg2:
        adapters['PostgreSQL'] = PostgresAdapter('PostgreSQL', {
            'host': 'localhost', 'port': 5432,
            'database': 'islamic_bank', 'user': 'bench', 'password': 'bench'
        })
    
    # Redis
    if redis:
        adapters['Redis'] = RedisAdapter('Redis', {
            'host': 'localhost', 'port': 6379, 'db': 0
        })
    
    # ScyllaDB
    if Cluster:
        adapters['ScyllaDB'] = ScyllaAdapter('ScyllaDB', {
            'contact_points': ['localhost'], 'port': 9042,
            'keyspace': 'islamic_bank'
        })
    
    # ClickHouse
    if CHClient:
        adapters['ClickHouse'] = ClickHouseAdapter('ClickHouse', {
            'host': 'localhost', 'port': 9000,
            'database': 'islamic_bank', 'user': 'default', 'password': ''
        })
    
    # OpenSearch
    if OpenSearch:
        adapters['OpenSearch'] = OpenSearchAdapter('OpenSearch', {
            'hosts': [{'host': 'localhost', 'port': 9200}],
            'http_auth': None, 'use_ssl': False, 'verify_certs': False
        })
    
    return adapters


def main():
    parser = argparse.ArgumentParser(description='Benchmark 5 databases across 4 access patterns')
    parser.add_argument('--warmup', type=int, default=100, help='Warmup runs')
    parser.add_argument('--runs', type=int, default=1000, help='Measurement runs')
    parser.add_argument('--dbs', nargs='+', 
                       choices=['PostgreSQL', 'Redis', 'ScyllaDB', 'ClickHouse', 'OpenSearch', 'all'],
                       default=['all'], help='Databases to benchmark')
    parser.add_argument('--patterns', nargs='+',
                       choices=['point_lookup_balance', 'range_scan_last50', 'aggregation_monthly', 'fulltext_zakat', 'all'],
                       default=['all'], help='Patterns to benchmark')
    parser.add_argument('--output', type=str, default='benchmark_results.json', help='Output JSON file')
    args = parser.parse_args()
    
    config = BenchmarkConfig(warmup_runs=args.warmup, measure_runs=args.runs)
    runner = BenchmarkRunner(config)
    
    # Create and connect adapters
    all_adapters = create_adapters()
    
    target_dbs = list(all_adapters.keys()) if 'all' in args.dbs else args.dbs
    for db_name in target_dbs:
        if db_name in all_adapters:
            adapter = all_adapters[db_name]
            if adapter.connect():
                runner.register_adapter(adapter)
            else:
                print(f"⚠️  Skipping {db_name} (connection failed)")
    
    if not runner.adapters:
        print("❌ No databases connected. Exiting.")
        return
    
    print(f"\n🚀 Starting benchmark with {len(runner.adapters)} databases")
    print(f"   Warmup: {config.warmup_runs}, Runs: {config.measure_runs}")
    
    # Run benchmarks
    runner.run_all()
    
    # Results
    runner.print_summary()
    runner.flag_unreasonable_pairs()
    runner.export_json(args.output)
    
    # Cleanup
    for adapter in runner.adapters.values():
        adapter.close()
    
    print("\n✅ Benchmark complete!")


if __name__ == "__main__":
    main()