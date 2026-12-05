# Islamic Digital Bank - Midterm Project

Polyglot persistence implementation for a digital Islamic bank with 5 databases serving 4 optimized access patterns.

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      SOURCE OF TRUTH                            │
│  ┌──────────────────┐         ┌────────────────────────────┐   │
│  │   PostgreSQL     │         │         immudb               │   │
│  │  Core Ledger     │         │  Tamper-Proof Contracts      │   │
│  │  Accounts, Txns  │         │  verifiedSet/Get/History     │   │
│  └────────┬─────────┘         └────────────────────────────┘   │
│           │ CDC (Debezium)                                       │
│           ▼                                                      │
│  ┌──────────────────┐                                           │
│  │      Kafka       │  islamicbank.core.transactions            │
│  │   (Change Log)   │  islamicbank.core.accounts                │
│  └────────┬─────────┘  islamicbank.core.contracts               │
│           │                                                      │
│  ┌────────┴────────┬────────────┬─────────────┬────────────┐   │
│  ▼                 ▼            ▼             ▼            ▼   │
│ ┌─────────┐  ┌──────────┐ ┌───────────┐ ┌────────┐ ┌────────┐ │
│ │ Redis   │  │ClickHouse│ │OpenSearch │ │ScyllaDB│ │  API   │ │
│ │ Cache   │  │  OLAP    │ │ Full-Text │ │ Feed   │ │Gateway │ │
│ └────┬────┘  └────┬─────┘ └─────┬─────┘ └────┬───┘ └────┬───┘ │
│      │            │           │            │         │       │
│      └────────────┴───────────┴────────────┴─────────┘       │
│                           │                                     │
│                    ┌──────▼──────┐                              │
│                    │  Grafana    │                              │
│                    │  Dashboard  │                              │
│                    └─────────────┘                              │
└─────────────────────────────────────────────────────────────────┘
```

## 🚀 Quick Start

### Prerequisites
- Docker Desktop / Docker Engine + Docker Compose
- 16GB+ RAM recommended (12GB minimum)
- 50GB free disk space

### 1. Start Infrastructure
```bash
cd task6-midterm
docker-compose up -d postgres immudb zookeeper kafka debezium redis clickhouse opensearch scylla
```

Wait for all health checks to pass (~2-3 minutes):
```bash
docker-compose ps
# All services should show "healthy"
```

### 2. Generate & Load Data (10M transactions)
```bash
docker-compose --profile init up data-gen
```
This takes ~10-15 minutes. Monitor with:
```bash
docker-compose logs -f data-gen
```

### 3. Configure CDC Connectors
```bash
# Start API (which configures connectors in background)
docker-compose up -d api

# Or manually via Kafka Connect REST API
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @api/connectors/opensearch-sink.json
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @api/connectors/clickhouse-sink.json
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @api/connectors/scylla-sink.json
```

Wait for connectors to start and process initial snapshot (~5 minutes):
```bash
curl http://localhost:8083/connectors/opensearch-sink/status
curl http://localhost:8083/connectors/clickhouse-sink/status
curl http://localhost:8083/connectors/scylla-sink/status
```

### 4. Start Serving Layer
```bash
docker-compose up -d api grafana
```

### 5. Verify Everything Works
```bash
# Health check
curl http://localhost:8000/health

# Pattern 1: Balance (Redis cache)
curl http://localhost:8000/accounts/ACC000001/balance

# Pattern 2: Last 50 transactions (ScyllaDB)
curl http://localhost:8000/accounts/ACC000001/transactions

# Pattern 3: Monthly aggregation (ClickHouse)
curl http://localhost:8000/analytics/monthly/2024/1

# Pattern 4: Full-text search (OpenSearch)
curl "http://localhost:8000/transactions/search?q=zakat"

# Contract verification (immudb)
curl http://localhost:8000/contracts/akad:1
curl http://localhost:8000/contracts/akad:1/history
```

### 6. Access Dashboards
- **API Docs**: http://localhost:8000/docs
- **Grafana**: http://localhost:3000 (admin/admin)
- **immudb UI**: http://localhost:8080 (immudb/immudb)
- **Kafka Connect**: http://localhost:8083

## 🧪 Load Testing

```bash
# Install k6
# macOS: brew install k6
# Linux: sudo apt-key adv --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69 && echo "deb https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list && sudo apt-get update && sudo apt-get install k6

# Run load test
cd task6-midterm/bench
k6 run --vus 50 --duration 5m benchmark.js

# Stress test
k6 run --vus 100 --duration 10m benchmark.js
```

## 🔄 Rebuild Derived Stores

If any derived store gets corrupted:

```bash
# Rebuild Redis from PostgreSQL
docker-compose exec api /app/rebuild_redis.sh

# Rebuild ClickHouse from Kafka
docker-compose exec api /app/rebuild_clickhouse.sh --kafka-replay

# Rebuild OpenSearch from Kafka (reset connector)
docker-compose exec api /app/rebuild_opensearch.sh

# Rebuild ScyllaDB from Kafka
docker-compose exec api /app/rebuild_scylla.sh
```

## 📁 Project Structure

```
task6-midterm/
├── docker-compose.yml          # Complete stack
├── docker-compose.dbs.yml      # 5 DBs only (Task 2)
├── init-postgres.sql           # PostgreSQL schema
├── init-clickhouse.sql         # ClickHouse schema + MVs
├── api/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                 # FastAPI with 4 patterns
│   └── connectors/             # Kafka Connect configs
├── data-gen/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── generate_data.py        # 10M row generator
├── dashboard/
│   ├── provisioning/           # Grafana auto-provisioning
│   │   ├── datasources/
│   │   └── dashboards/
│   └── dashboards/
│       └── islamic-bank-overview.json
├── bench/
│   └── benchmark.js            # k6 load test
├── docs/
│   ├── POLYGLOT_DESIGN.md      # Architecture document
│   └── P08_CHECKLIST.md        # Grading checklist
└── README.md
```

## 🔧 Access Patterns & Stores

| Pattern | Query | Primary Store | Why |
|---------|-------|---------------|-----|
| **Point Lookup** | Balance per account | **Redis** | Sub-ms cache, TTL refresh |
| **Range Scan** | Last 50 txns/account | **ScyllaDB** | Partitioned by account_id, clustered by timestamp DESC |
| **Aggregation** | Monthly totals | **ClickHouse** | Columnar + Materialized Views (pre-aggregated) |
| **Full-Text** | Description contains "zakat" | **OpenSearch** | Inverted index + Indonesian analyzer |

## 📊 Unreasonable Pairs (Don't Use)

| Store | Pattern | Reason |
|-------|---------|--------|
| Redis | Aggregation | No aggregation engine, requires full scan |
| Redis | Full-Text | No inverted index (needs RedisSearch module) |
| ScyllaDB | Full-Text | No full-text search (SASI deprecated) |
| ClickHouse | Point Lookup | Columnar, scans parts even with PK |
| OpenSearch | Point Lookup | Document model, not optimized for ACID reads |

## 📚 Related Tasks

- **Task 1**: `task1-hashchain/` - Hash chain + immudb demo
- **Task 2**: `task2-5dbs/` - 5 DB docker-compose + data generator
- **Task 3**: `task3-benchmark/` - Benchmark framework
- **Task 4**: `task4-polyglot/` - Polyglot design document + rebuild scripts
- **Task 5**: `task5-notes/` - Kleppmann Ch 3/6 + Distributed Systems P7 notes

## 🛑 Cleanup

```bash
# Stop all services
docker-compose down

# Remove all data (including volumes)
docker-compose down -v

# Remove images
docker-compose down --rmi all
```

## 📝 License

MIT License - Educational use for midterm project.