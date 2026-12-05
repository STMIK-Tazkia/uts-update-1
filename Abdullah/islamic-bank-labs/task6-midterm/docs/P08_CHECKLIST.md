# P08 Midterm Project Checklist

## 🎯 Project Requirements (All Must Pass)

### 1. End-to-End Pipeline ✅
- [ ] **Data Generator** produces 100k accounts + 10M transactions
- [ ] **PostgreSQL** loaded as source of truth (core schema)
- [ ] **immudb** stores contract versions with verifiedSet/Get
- [ ] **Debezium CDC** captures PostgreSQL changes → Kafka
- [ ] **Redis** rebuilt from PostgreSQL (balances + recent txns)
- [ ] **ClickHouse** rebuilt from Kafka (OLAP + Materialized Views)
- [ ] **OpenSearch** rebuilt from Kafka (full-text search)
- [ ] **ScyllaDB** rebuilt from Kafka (transaction feed)
- [ ] **API** serves all 4 patterns from optimal store

### 2. Four Access Patterns Implemented ✅

| Pattern | Endpoint | Primary Store | Fallback | SLA |
|---------|----------|---------------|----------|-----|
| **Point Lookup** | `GET /accounts/{id}/balance` | Redis | PostgreSQL | P99 < 50ms |
| **Range Scan** | `GET /accounts/{id}/transactions` | ScyllaDB | PostgreSQL | P99 < 200ms |
| **Aggregation** | `GET /analytics/monthly/{y}/{m}` | ClickHouse MV | PostgreSQL | P99 < 1s |
| **Full-Text** | `GET /transactions/search?q=zakat` | OpenSearch | PostgreSQL | P99 < 500ms |

### 3. Dashboard / Queries ✅
- [ ] **Grafana** dashboard with 12+ panels
- [ ] **ClickHouse** datasource for analytics panels
- [ ] **PostgreSQL** datasource for account panels
- [ ] **Prometheus** datasource for API/DB metrics
- [ ] Panels: Monthly P&L, Zakat trends, Txn types, Top merchants, DB latency, API rates

### 4. Contract Verification (immudb) ✅
- [ ] `verifiedSet` for akad:1 v1 and v2
- [ ] `verifiedGet` returns cryptographic proof
- [ ] `history` shows both versions
- [ ] `safeGet` provides inclusion proof
- [ ] Tampering detection demonstrated

### 5. Derived Store Rebuild ✅
- [ ] `rebuild_redis.sh` - from PostgreSQL
- [ ] `rebuild_clickhouse.sh` - from Kafka/PostgreSQL
- [ ] `rebuild_opensearch.sh` - from Kafka (Debezium sink)
- [ ] `rebuild_scylla.sh` - from Kafka (DSBulk)
- [ ] Validation scripts verify row counts & checksums
- [ ] Rebuild time < 45 minutes for all stores

### 6. Load Testing (k6) ✅
- [ ] 50 VUs sustained for 5 minutes
- [ ] 100 VUs stress test for 5 minutes
- [ ] All 4 patterns tested in each iteration
- [ ] Thresholds: P95/P99 latency, error rate < 1%
- [ ] Results exported and analyzed

### 7. Polyglot Design Document ✅
- [ ] Source of Truth stores defined
- [ ] Derived stores with rebuild procedures
- [ ] Data contracts (Avro/Protobuf)
- [ ] CDC pipeline architecture
- [ ] Disaster recovery scenarios
- [ ] Cost estimates

### 8. Demo Script (5 minutes) ✅
- [ ] Show data generation
- [ ] Show CDC pipeline flow
- [ ] Show API serving from different stores
- [ ] Show Grafana dashboard
- [ ] Show immudb verification
- [ ] Show rebuild of one derived store
- [ ] Show k6 load test results

---

## 📋 Technical Validation

### Data Integrity
- [ ] PostgreSQL: 100k accounts, 10M transactions
- [ ] Referential integrity: FK constraints enforced
- [ ] Sharia metadata: zakat_category, fatwa_ref populated
- [ ] Partitioning: Monthly partitions on transactions
- [ ] Indexes: All 4 patterns have supporting indexes

### CDC Pipeline
- [ ] Debezium connector running (PostgreSQL → Kafka)
- [ ] Kafka topics: islamicbank.core.transactions, accounts, contracts
- [ ] ClickHouse Kafka Engine consuming
- [ ] OpenSearch Sink Connector configured
- [ ] ScyllaDB Sink Connector configured
- [ ] Redis updater consumer running

### API Correctness
- [ ] `/accounts/{id}/balance` returns correct balance
- [ ] `/accounts/{id}/transactions` returns last 50 in desc order
- [ ] `/analytics/monthly/{y}/{m}` matches PostgreSQL aggregation
- [ ] `/transactions/search?q=zakat` finds zakat transactions
- [ ] `/contracts/akad:1` verified=true with hash
- [ ] Error handling: 404 for missing accounts, 500 for DB errors

### Performance Baselines
| Pattern | Target P99 | Measured P99 | Pass |
|---------|------------|--------------|------|
| Balance (Redis) | < 50ms | | ☐ |
| Balance (PG fallback) | < 200ms | | ☐ |
| Transactions (Scylla) | < 200ms | | ☐ |
| Transactions (PG fallback) | < 500ms | | ☐ |
| Monthly (ClickHouse MV) | < 1s | | ☐ |
| Monthly (PG fallback) | < 3s | | ☐ |
| Search (OpenSearch) | < 500ms | | ☐ |
| Search (PG fallback) | < 1s | | ☐ |

### Monitoring
- [ ] Prometheus metrics exposed at `/metrics`
- [ ] DB query latency histograms per store/operation
- [ ] Cache hit/miss rates tracked
- [ ] API request rate by endpoint/status
- [ ] Grafana alerts configured for:
  - API P99 > 1s
  - Error rate > 1%
  - Replication lag > 10s
  - Cache hit rate < 80%

---

## 🚀 Deployment Checklist

### Docker Compose
- [ ] `docker-compose.yml` starts all 9 services
- [ ] Health checks pass for all databases
- [ ] Networks: islamic-bank-network
- [ ] Volumes: Persistent data for all stores
- [ ] Resource limits: Memory constraints set

### Profiles
- [ ] `docker-compose up -d` (infrastructure)
- [ ] `docker-compose --profile init up data-gen` (data load)
- [ ] `docker-compose up -d api grafana` (serving)
- [ ] `docker-compose --profile bench run bench` (load test)

### Data Loading
- [ ] `generate_data.py` creates accounts.csv + transactions JSONL
- [ ] PostgreSQL COPY loads 10M rows in < 10 minutes
- [ ] ClickHouse loads via Kafka Engine or PostgreSQL engine
- [ ] OpenSearch bulk indexing via Debezium sink
- [ ] ScyllaDB loads via DSBulk from Kafka
- [ ] Redis loads via custom consumer

---

## 📝 Submission Package

### Required Files
- [ ] `docker-compose.yml` - Complete stack
- [ ] `api/` - FastAPI application
- [ ] `dashboard/` - Grafana provisioning + dashboards
- [ ] `bench/benchmark.js` - k6 load test
- [ ] `docs/POLYGLOT_DESIGN.md` - Architecture document
- [ ] `docs/P08_CHECKLIST.md` - This checklist
- [ ] `README.md` - Run instructions

### Demo Video (Optional but Recommended)
- [ ] 5-minute recorded demo
- [ ] Narrated walkthrough
- [ ] Shows all checklist items

---

## 🏆 Grading Criteria (Self-Assessment)

| Category | Weight | Status |
|----------|--------|--------|
| Pipeline Completeness | 25% | ☐ |
| Four Patterns Correct | 25% | ☐ |
| Dashboard/Queries | 15% | ☐ |
| Contract Verification | 10% | ☐ |
| Rebuild Procedures | 10% | ☐ |
| Load Test Results | 10% | ☐ |
| Documentation | 5% | ☐ |
| **Total** | **100%** | **☐** |

---

## 📅 Timeline (This Week)

| Day | Focus | Deliverable |
|-----|-------|-------------|
| Mon | Infrastructure + Data Gen | All DBs running, 10M rows loaded |
| Tue | CDC Pipeline + Derived Stores | Kafka → Redis/CH/OS/Scylla |
| Wed | API Implementation | 4 patterns + immudb endpoints |
| Thu | Grafana Dashboard | 12 panels, 3 datasources |
| Fri | Load Test + Polish | k6 run, checklist complete, demo prep |

---

**Sign-off:** _________________________ **Date:** _______________