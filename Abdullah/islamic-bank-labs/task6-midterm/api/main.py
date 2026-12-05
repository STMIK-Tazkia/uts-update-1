#!/usr/bin/env python3
"""
Islamic Digital Bank - Polyglot Persistence API
Serves data from the appropriate store for each access pattern.
"""

import os
import time
import logging
import asyncio
from contextlib import asynccontextmanager
from typing import List, Optional, Dict, Any
from datetime import datetime, timedelta

import psycopg2
from psycopg2.pool import SimpleConnectionPool
import redis
from clickhouse_driver import Client as CHClient
from opensearchpy import OpenSearch
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from immudb.client import ImmudbClient
from fastapi import FastAPI, HTTPException, Query, Depends, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from prometheus_client import Counter, Histogram, Gauge, generate_latest
from starlette.responses import Response

# ============================================================
# CONFIGURATION
# ============================================================

class Settings:
    POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "localhost")
    POSTGRES_PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
    POSTGRES_DB: str = os.getenv("POSTGRES_DB", "islamic_bank")
    POSTGRES_USER: str = os.getenv("POSTGRES_USER", "bench")
    POSTGRES_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "bench")
    
    REDIS_HOST: str = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT: int = int(os.getenv("REDIS_PORT", "6379"))
    
    CLICKHOUSE_HOST: str = os.getenv("CLICKHOUSE_HOST", "localhost")
    CLICKHOUSE_PORT: int = int(os.getenv("CLICKHOUSE_PORT", "9000"))
    CLICKHOUSE_DB: str = os.getenv("CLICKHOUSE_DB", "islamic_bank")
    
    OPENSEARCH_HOST: str = os.getenv("OPENSEARCH_HOST", "localhost")
    OPENSEARCH_PORT: int = int(os.getenv("OPENSEARCH_PORT", "9200"))
    
    SCYLLA_HOST: str = os.getenv("SCYLLA_HOST", "localhost")
    SCYLLA_PORT: int = int(os.getenv("SCYLLA_PORT", "9042"))
    SCYLLA_KEYSPACE: str = os.getenv("SCYLLA_KEYSPACE", "islamic_bank")
    
    IMMUDB_HOST: str = os.getenv("IMMUDB_HOST", "localhost")
    IMMUDB_PORT: int = int(os.getenv("IMMUDB_PORT", "3322"))
    IMMUDB_USER: str = os.getenv("IMMUDB_USER", "immudb")
    IMMUDB_PASS: str = os.getenv("IMMUDB_PASS", "immudb")
    IMMUDB_DB: str = os.getenv("IMMUDB_DB", "contracts")


settings = Settings()

# ============================================================
# METRICS
# ============================================================

REQUEST_COUNT = Counter('api_requests_total', 'Total API requests', ['endpoint', 'method', 'status'])
REQUEST_LATENCY = Histogram('api_request_latency_seconds', 'Request latency', ['endpoint'])
DB_QUERY_LATENCY = Histogram('db_query_latency_seconds', 'Database query latency', ['store', 'operation'])
CACHE_HIT = Counter('cache_hit_total', 'Cache hits', ['store'])
CACHE_MISS = Counter('cache_miss_total', 'Cache misses', ['store'])

# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================================
# DATABASE CONNECTIONS
# ============================================================

class DatabaseManager:
    def __init__(self):
        self.pg_pool: Optional[SimpleConnectionPool] = None
        self.redis_client: Optional[redis.Redis] = None
        self.ch_client: Optional[CHClient] = None
        self.os_client: Optional[OpenSearch] = None
        self.scylla_session = None
        self.immudb_client: Optional[ImmudbClient] = None
    
    async def connect(self):
        # PostgreSQL
        self.pg_pool = SimpleConnectionPool(
            5, 20,
            host=settings.POSTGRES_HOST,
            port=settings.POSTGRES_PORT,
            database=settings.POSTGRES_DB,
            user=settings.POSTGRES_USER,
            password=settings.POSTGRES_PASSWORD
        )
        logger.info("✅ PostgreSQL pool created")
        
        # Redis
        self.redis_client = redis.Redis(
            host=settings.REDIS_HOST,
            port=settings.REDIS_PORT,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5
        )
        self.redis_client.ping()
        logger.info("✅ Redis connected")
        
        # ClickHouse
        self.ch_client = CHClient(
            host=settings.CLICKHOUSE_HOST,
            port=settings.CLICKHOUSE_PORT,
            database=settings.CLICKHOUSE_DB
        )
        self.ch_client.execute("SELECT 1")
        logger.info("✅ ClickHouse connected")
        
        # OpenSearch
        self.os_client = OpenSearch(
            hosts=[{'host': settings.OPENSEARCH_HOST, 'port': settings.OPENSEARCH_PORT}],
            http_auth=None,
            use_ssl=False,
            verify_certs=False,
            timeout=10
        )
        self.os_client.info()
        logger.info("✅ OpenSearch connected")
        
        # ScyllaDB
        cluster = Cluster([settings.SCYLLA_HOST], port=settings.SCYLLA_PORT)
        self.scylla_session = cluster.connect(settings.SCYLLA_KEYSPACE)
        logger.info("✅ ScyllaDB connected")
        
        # immudb
        self.immudb_client = ImmudbClient(host=settings.IMMUDB_HOST, port=settings.IMMUDB_PORT)
        self.immudb_client.login(settings.IMMUDB_USER, settings.IMMUDB_PASS)
        self.immudb_client.useDatabase(settings.IMMUDB_DB)
        logger.info("✅ immudb connected")
    
    async def close(self):
        if self.pg_pool:
            self.pg_pool.closeall()
        if self.redis_client:
            self.redis_client.close()
        if self.ch_client:
            self.ch_client.disconnect()
        if self.os_client:
            self.os_client.close()
        if self.scylla_session:
            self.scylla_session.cluster.shutdown()
        logger.info("🔌 All database connections closed")


db_manager = DatabaseManager()

@asynccontextmanager
async def lifespan(app: FastAPI):
    await db_manager.connect()
    yield
    await db_manager.close()

# ============================================================
# FASTAPI APP
# ============================================================

app = FastAPI(
    title="Islamic Digital Bank API",
    description="Polyglot persistence API serving from optimal store per access pattern",
    version="1.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ============================================================
# PYDANTIC MODELS
# ============================================================

class BalanceResponse(BaseModel):
    account_id: str
    balance: float
    currency: str = "IDR"
    last_updated: str
    source: str  # "redis" or "postgresql"

class TransactionResponse(BaseModel):
    txn_id: str
    account_id: str
    amount: float
    currency: str
    txn_type: str
    description: str
    timestamp: str
    merchant: str
    balance_after: float

class TransactionListResponse(BaseModel):
    account_id: str
    transactions: List[TransactionResponse]
    count: int
    source: str

class MonthlySummaryResponse(BaseModel):
    month: str
    txn_count: int
    total_credits: float
    total_debits: float
    total_zakat: float
    active_accounts: int
    source: str

class SearchResult(BaseModel):
    txn_id: str
    account_id: str
    amount: float
    currency: str
    txn_type: str
    description: str
    timestamp: str
    merchant: str
    score: float

class SearchResponse(BaseModel):
    query: str
    results: List[SearchResult]
    total: int
    took_ms: float
    source: str

class ContractResponse(BaseModel):
    contract_id: str
    version: int
    content: str
    timestamp: str
    hash: str
    verified: bool

class HealthResponse(BaseModel):
    status: str
    timestamp: str
    stores: Dict[str, str]
    version: str = "1.0.0"

# ============================================================
# DEPENDENCIES
# ============================================================

def get_pg_conn():
    conn = db_manager.pg_pool.getconn()
    try:
        yield conn
    finally:
        db_manager.pg_pool.putconn(conn)

# ============================================================
# HELPER FUNCTIONS
# ============================================================

async def record_metrics(endpoint: str, method: str, status: int, latency: float):
    REQUEST_COUNT.labels(endpoint=endpoint, method=method, status=status).inc()
    REQUEST_LATENCY.labels(endpoint=endpoint).observe(latency)

# ============================================================
# PATTERN 1: Balance per Account (Point Lookup)
# Strategy: Redis cache → PostgreSQL fallback
# ============================================================

@app.get("/accounts/{account_id}/balance", response_model=BalanceResponse, tags=["Pattern 1: Point Lookup"])
async def get_account_balance(account_id: str):
    """Get current balance for an account - optimized with Redis cache"""
    start = time.perf_counter()
    
    try:
        # Try Redis first (sub-millisecond)
        redis_key = f"balance:{account_id}"
        cached = db_manager.redis_client.hgetall(redis_key)
        
        if cached and 'current_balance' in cached:
            CACHE_HIT.labels(store='redis').inc()
            DB_QUERY_LATENCY.labels(store='redis', operation='hgetall').observe(time.perf_counter() - start)
            
            await record_metrics("/accounts/{account_id}/balance", "GET", 200, time.perf_counter() - start)
            return BalanceResponse(
                account_id=account_id,
                balance=float(cached['current_balance']),
                currency="IDR",
                last_updated=cached.get('last_updated', datetime.now().isoformat()),
                source="redis"
            )
        
        CACHE_MISS.labels(store='redis').inc()
        
        # Fallback to PostgreSQL
        with db_manager.pg_pool.getconn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT balance_after, timestamp 
                    FROM core.transactions 
                    WHERE account_id = %s 
                    ORDER BY timestamp DESC 
                    LIMIT 1
                """, (account_id,))
                row = cur.fetchone()
        
        DB_QUERY_LATENCY.labels(store='postgresql', operation='point_lookup').observe(time.perf_counter() - start)
        
        if not row:
            raise HTTPException(status_code=404, detail=f"Account {account_id} not found or no transactions")
        
        balance, timestamp = row
        
        # Warm cache for next request
        db_manager.redis_client.hset(redis_key, mapping={
            'current_balance': str(balance),
            'last_updated': timestamp.isoformat() if isinstance(timestamp, datetime) else str(timestamp)
        })
        db_manager.redis_client.expire(redis_key, 300)  # 5 min TTL
        
        await record_metrics("/accounts/{account_id}/balance", "GET", 200, time.perf_counter() - start)
        return BalanceResponse(
            account_id=account_id,
            balance=float(balance),
            currency="IDR",
            last_updated=timestamp.isoformat() if isinstance(timestamp, datetime) else str(timestamp),
            source="postgresql"
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Balance lookup failed for {account_id}: {e}")
        await record_metrics("/accounts/{account_id}/balance", "GET", 500, time.perf_counter() - start)
        raise HTTPException(status_code=500, detail="Internal server error")


# ============================================================
# PATTERN 2: Last 50 Transactions (Range Scan)
# Strategy: ScyllaDB (partitioned by account_id, clustered by timestamp DESC)
# Fallback: PostgreSQL
# ============================================================

@app.get("/accounts/{account_id}/transactions", response_model=TransactionListResponse, tags=["Pattern 2: Range Scan"])
async def get_last_transactions(
    account_id: str,
    limit: int = Query(50, ge=1, le=100)
):
    """Get last N transactions for an account - optimized with ScyllaDB"""
    start = time.perf_counter()
    
    try:
        # Try ScyllaDB first (partitioned by account_id)
        stmt = SimpleStatement(
            "SELECT txn_id, amount, currency, txn_type, description, timestamp, merchant, balance_after "
            "FROM account_txns WHERE account_id = %s LIMIT %s",
            fetch_size=limit
        )
        rows = db_manager.scylla_session.execute(stmt, (account_id, limit))
        
        transactions = []
        for row in rows:
            transactions.append(TransactionResponse(
                txn_id=row.txn_id,
                account_id=account_id,
                amount=float(row.amount),
                currency=row.currency,
                txn_type=row.txn_type,
                description=row.description,
                timestamp=row.timestamp.isoformat() if row.timestamp else "",
                merchant=row.merchant or "",
                balance_after=float(row.balance_after)
            ))
        
        DB_QUERY_LATENCY.labels(store='scylladb', operation='range_scan').observe(time.perf_counter() - start)
        
        if transactions:
            await record_metrics("/accounts/{account_id}/transactions", "GET", 200, time.perf_counter() - start)
            return TransactionListResponse(
                account_id=account_id,
                transactions=transactions,
                count=len(transactions),
                source="scylladb"
            )
        
        # Fallback to PostgreSQL
        with db_manager.pg_pool.getconn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT txn_id, amount, currency, txn_type, description, timestamp, merchant, balance_after
                    FROM core.transactions
                    WHERE account_id = %s
                    ORDER BY timestamp DESC
                    LIMIT %s
                """, (account_id, limit))
                rows = cur.fetchall()
        
        DB_QUERY_LATENCY.labels(store='postgresql', operation='range_scan').observe(time.perf_counter() - start)
        
        transactions = []
        for row in rows:
            transactions.append(TransactionResponse(
                txn_id=row[0],
                account_id=account_id,
                amount=float(row[1]),
                currency=row[2],
                txn_type=row[3],
                description=row[4],
                timestamp=row[5].isoformat() if row[5] else "",
                merchant=row[6] or "",
                balance_after=float(row[7])
            ))
        
        await record_metrics("/accounts/{account_id}/transactions", "GET", 200, time.perf_counter() - start)
        return TransactionListResponse(
            account_id=account_id,
            transactions=transactions,
            count=len(transactions),
            source="postgresql"
        )
        
    except Exception as e:
        logger.error(f"Transaction lookup failed for {account_id}: {e}")
        await record_metrics("/accounts/{account_id}/transactions", "GET", 500, time.perf_counter() - start)
        raise HTTPException(status_code=500, detail="Internal server error")


# ============================================================
# PATTERN 3: Monthly Transaction Totals (Aggregation)
# Strategy: ClickHouse (Materialized View - pre-aggregated)
# Fallback: PostgreSQL
# ============================================================

@app.get("/analytics/monthly/{year}/{month}", response_model=MonthlySummaryResponse, tags=["Pattern 3: Aggregation"])
async def get_monthly_summary(year: int, month: int):
    """Get monthly transaction totals - optimized with ClickHouse MV"""
    start = time.perf_counter()
    
    try:
        month_start = datetime(year, month, 1)
        if month == 12:
            month_end = datetime(year + 1, 1, 1)
        else:
            month_end = datetime(year, month + 1, 1)
        
        # Try ClickHouse materialized view (pre-aggregated)
        result = db_manager.ch_client.execute("""
            SELECT 
                toStartOfMonth(timestamp) as month,
                COUNT() as txn_count,
                SUM(CASE WHEN entry_type = 'credit' THEN amount ELSE 0 END) as total_credits,
                SUM(CASE WHEN entry_type = 'debit' THEN amount ELSE 0 END) as total_debits,
                SUM(CASE WHEN txn_type = 'zakat' THEN amount ELSE 0 END) as total_zakat,
                uniq(account_id) as active_accounts
            FROM islamic_bank.transactions
            WHERE timestamp >= %(start)s AND timestamp < %(end)s
            GROUP BY month
        """, {'start': month_start, 'end': month_end})
        
        DB_QUERY_LATENCY.labels(store='clickhouse', operation='aggregation').observe(time.perf_counter() - start)
        
        if result:
            row = result[0]
            await record_metrics("/analytics/monthly/{year}/{month}", "GET", 200, time.perf_counter() - start)
            return MonthlySummaryResponse(
                month=row[0].strftime("%Y-%m"),
                txn_count=row[1],
                total_credits=float(row[2]),
                total_debits=float(row[3]),
                total_zakat=float(row[4]),
                active_accounts=row[5],
                source="clickhouse"
            )
        
        # Fallback to PostgreSQL
        with db_manager.pg_pool.getconn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT 
                        COUNT(*),
                        SUM(amount) FILTER (WHERE txn_type IN ('deposit', 'transfer_in', 'profit_share')),
                        SUM(amount) FILTER (WHERE txn_type IN ('withdrawal', 'transfer_out', 'payment', 'fee')),
                        SUM(amount) FILTER (WHERE txn_type = 'zakat'),
                        COUNT(DISTINCT account_id)
                    FROM core.transactions
                    WHERE timestamp >= %s AND timestamp < %s
                """, (month_start, month_end))
                row = cur.fetchone()
        
        DB_QUERY_LATENCY.labels(store='postgresql', operation='aggregation').observe(time.perf_counter() - start)
        
        await record_metrics("/analytics/monthly/{year}/{month}", "GET", 200, time.perf_counter() - start)
        return MonthlySummaryResponse(
            month=month_start.strftime("%Y-%m"),
            txn_count=row[0] or 0,
            total_credits=float(row[1] or 0),
            total_debits=float(row[2] or 0),
            total_zakat=float(row[3] or 0),
            active_accounts=row[4] or 0,
            source="postgresql"
        )
        
    except Exception as e:
        logger.error(f"Monthly summary failed for {year}-{month}: {e}")
        await record_metrics("/analytics/monthly/{year}/{month}", "GET", 500, time.perf_counter() - start)
        raise HTTPException(status_code=500, detail="Internal server error")


# ============================================================
# PATTERN 4: Full-Text Search "zakat" (Text Search)
# Strategy: OpenSearch (Inverted Index with Indonesian Analyzer)
# Fallback: PostgreSQL (GIN index)
# ============================================================

@app.get("/transactions/search", response_model=SearchResponse, tags=["Pattern 4: Full-Text Search"])
async def search_transactions(
    q: str = Query(..., min_length=1, description="Search query"),
    size: int = Query(20, ge=1, le=100),
    from_: int = Query(0, ge=0, alias="from")
):
    """Search transactions by description - optimized with OpenSearch"""
    start = time.perf_counter()
    
    try:
        # Try OpenSearch first
        search_body = {
            "from": from_,
            "size": size,
            "query": {
                "multi_match": {
                    "query": q,
                    "fields": ["description^2", "merchant", "txn_type"],
                    "analyzer": "indonesian",
                    "fuzziness": "AUTO"
                }
            },
            "highlight": {
                "fields": {
                    "description": {"number_of_fragments": 1}
                }
            },
            "sort": [{"timestamp": {"order": "desc"}}]
        }
        
        response = db_manager.os_client.search(
            index="transactions-*",
            body=search_body
        )
        
        DB_QUERY_LATENCY.labels(store='opensearch', operation='fulltext_search').observe(time.perf_counter() - start)
        
        results = []
        for hit in response['hits']['hits']:
            source = hit['_source']
            results.append(SearchResult(
                txn_id=source['txn_id'],
                account_id=source['account_id'],
                amount=source['amount'],
                currency=source['currency'],
                txn_type=source['txn_type'],
                description=source['description'],
                timestamp=source['timestamp'],
                merchant=source.get('merchant', ''),
                score=hit['_score']
            ))
        
        await record_metrics("/transactions/search", "GET", 200, time.perf_counter() - start)
        return SearchResponse(
            query=q,
            results=results,
            total=response['hits']['total']['value'],
            took_ms=response['took'],
            source="opensearch"
        )
        
    except Exception as e:
        logger.warning(f"OpenSearch search failed, falling back to PostgreSQL: {e}")
        
        # Fallback to PostgreSQL GIN index
        try:
            with db_manager.pg_pool.getconn() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT txn_id, account_id, amount, currency, txn_type, description, timestamp, merchant
                        FROM core.transactions
                        WHERE to_tsvector('indonesian', description) @@ plainto_tsquery('indonesian', %s)
                        ORDER BY timestamp DESC
                        LIMIT %s OFFSET %s
                    """, (q, size, from_))
                    rows = cur.fetchall()
            
            DB_QUERY_LATENCY.labels(store='postgresql', operation='fulltext_search').observe(time.perf_counter() - start)
            
            results = []
            for row in rows:
                results.append(SearchResult(
                    txn_id=row[0],
                    account_id=row[1],
                    amount=float(row[2]),
                    currency=row[3],
                    txn_type=row[4],
                    description=row[5],
                    timestamp=row[6].isoformat() if row[6] else "",
                    merchant=row[7] or "",
                    score=1.0
                ))
            
            await record_metrics("/transactions/search", "GET", 200, time.perf_counter() - start)
            return SearchResponse(
                query=q,
                results=results,
                total=len(results),
                took_ms=(time.perf_counter() - start) * 1000,
                source="postgresql"
            )
            
        except Exception as pg_e:
            logger.error(f"PostgreSQL search also failed: {pg_e}")
            await record_metrics("/transactions/search", "GET", 500, time.perf_counter() - start)
            raise HTTPException(status_code=500, detail="Search service unavailable")


# ============================================================
# CONTRACT VERIFICATION (immudb)
# ============================================================

@app.get("/contracts/{contract_id}", response_model=ContractResponse, tags=["Contracts"])
async def get_contract(contract_id: str, verified: bool = True):
    """Get contract with cryptographic verification from immudb"""
    start = time.perf_counter()
    
    try:
        if verified:
            entry = db_manager.immudb_client.verifiedGet(contract_id.encode())
            verified_flag = entry.verified
        else:
            entry = db_manager.immudb_client.get(contract_id.encode())
            verified_flag = False
        
        if not entry.value:
            raise HTTPException(status_code=404, detail=f"Contract {contract_id} not found")
        
        DB_QUERY_LATENCY.labels(store='immudb', operation='verified_get').observe(time.perf_counter() - start)
        
        import json
        contract_data = json.loads(entry.value.decode())
        
        await record_metrics("/contracts/{contract_id}", "GET", 200, time.perf_counter() - start)
        return ContractResponse(
            contract_id=contract_id,
            version=entry.index,
            content=entry.value.decode(),
            timestamp=datetime.fromtimestamp(entry.timestamp / 1000).isoformat() if entry.timestamp else "",
            hash=entry.id,
            verified=verified_flag
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Contract lookup failed for {contract_id}: {e}")
        await record_metrics("/contracts/{contract_id}", "GET", 500, time.perf_counter() - start)
        raise HTTPException(status_code=500, detail="Internal server error")


@app.get("/contracts/{contract_id}/history", tags=["Contracts"])
async def get_contract_history(contract_id: str):
    """Get full version history of a contract"""
    try:
        history = db_manager.immudb_client.history(contract_id.encode())
        
        results = []
        for entry in history:
            results.append({
                "version": entry.index,
                "content": entry.value.decode() if entry.value else None,
                "timestamp": datetime.fromtimestamp(entry.timestamp / 1000).isoformat() if entry.timestamp else "",
                "hash": entry.id
            })
        
        return {"contract_id": contract_id, "versions": results}
        
    except Exception as e:
        logger.error(f"Contract history failed for {contract_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


# ============================================================
# HEALTH & METRICS
# ============================================================

@app.get("/health", response_model=HealthResponse, tags=["System"])
async def health_check():
    """Health check endpoint"""
    stores = {}
    
    # Check each store
    try:
        db_manager.pg_pool.getconn().close()
        stores["postgresql"] = "healthy"
    except:
        stores["postgresql"] = "unhealthy"
    
    try:
        db_manager.redis_client.ping()
        stores["redis"] = "healthy"
    except:
        stores["redis"] = "unhealthy"
    
    try:
        db_manager.ch_client.execute("SELECT 1")
        stores["clickhouse"] = "healthy"
    except:
        stores["clickhouse"] = "unhealthy"
    
    try:
        db_manager.os_client.cluster.health()
        stores["opensearch"] = "healthy"
    except:
        stores["opensearch"] = "unhealthy"
    
    try:
        db_manager.scylla_session.execute("SELECT now() FROM system.local")
        stores["scylladb"] = "healthy"
    except:
        stores["scylladb"] = "unhealthy"
    
    try:
        db_manager.immudb_client.healthCheck()
        stores["immudb"] = "healthy"
    except:
        stores["immudb"] = "unhealthy"
    
    overall = "healthy" if all(v == "healthy" for v in stores.values()) else "degraded"
    
    return HealthResponse(
        status=overall,
        timestamp=datetime.now().isoformat(),
        stores=stores
    )


@app.get("/metrics", tags=["System"])
async def metrics():
    """Prometheus metrics endpoint"""
    return Response(content=generate_latest(), media_type="text/plain")


# ============================================================
# CDC CONNECTOR MANAGEMENT
# ============================================================

@app.post("/admin/connectors/configure", tags=["Admin"])
async def configure_connectors(background_tasks: BackgroundTasks):
    """Configure Debezium sink connectors for derived stores"""
    background_tasks.add_task(setup_connectors)
    return {"message": "Connector configuration started in background"}


async def setup_connectors():
    """Setup Kafka Connect sink connectors"""
    import httpx
    
    connectors = {
        "opensearch-sink": {
            "connector.class": "io.debezium.connector.opensearch.OpenSearchSinkConnector",
            "topics": "islamicbank.core.transactions",
            "connection.url": f"http://{settings.OPENSEARCH_HOST}:{settings.OPENSEARCH_PORT}",
            "key.ignore": "true",
            "schema.ignore": "true",
            "type.name": "_doc",
            "errors.tolerance": "all",
            "errors.log.enable": "true"
        },
        "clickhouse-sink": {
            "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
            "topics": "islamicbank.core.transactions",
            "clickhouse.host": settings.CLICKHOUSE_HOST,
            "clickhouse.port": str(settings.CLICKHOUSE_PORT),
            "clickhouse.database": settings.CLICKHOUSE_DB,
            "clickhouse.table": "transactions",
            "clickhouse.username": "default",
            "clickhouse.password": "",
            "errors.tolerance": "all"
        },
        "scylla-sink": {
            "connector.class": "com.datastax.oss.kafka.sink.CassandraSinkConnector",
            "topics": "islamicbank.core.transactions",
            "contactPoints": settings.SCYLLA_HOST,
            "port": str(settings.SCYLLA_PORT),
            "keyspace": settings.SCYLLA_KEYSPACE,
            "table": "account_txns",
            "maxConcurrentRequests": "100",
            "maxNumberOfRecordsInBatch": "50"
        }
    }
    
    async with httpx.AsyncClient() as client:
        for name, config in connectors.items():
            try:
                # Delete if exists
                await client.delete(f"http://localhost:8083/connectors/{name}")
                # Create new
                response = await client.post(
                    "http://localhost:8083/connectors",
                    json={"name": name, "config": config}
                )
                logger.info(f"Connector {name}: {response.status_code}")
            except Exception as e:
                logger.error(f"Failed to configure {name}: {e}")


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)