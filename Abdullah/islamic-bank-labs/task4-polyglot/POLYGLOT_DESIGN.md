# Polyglot Persistence Architecture for Digital Islamic Bank

> **Version**: 1.0  
> **Date**: 2024  
> **Classification**: Internal - Architecture Decision Record

---

## Executive Summary

This document defines the polyglot persistence architecture for a digital Islamic bank, specifying:
- **Source of Truth** stores (immutable, auditable, regulatory compliant)
- **Derived stores** (rebuildable, purpose-optimized)
- **Rebuild mechanisms** for disaster recovery
- **Data contracts** ensuring consistency across stores

---

## 1. Architecture Overview

```mermaid
flowchart TB
    subgraph "SOURCE OF TRUTH (Immutable, Auditable)"
        A[PostgreSQL<br/>Core Ledger & Contracts]
        B[immudb<br/>Tamper-Proof Audit Trail]
    end
    
    subgraph "CHANGE DATA CAPTURE"
        C[Debezium<br/>PostgreSQL → Kafka]
        D[immudb Verification<br/>Merkle Proofs]
    end
    
    subgraph "DERIVED STORES (Rebuildable)"
        E[Redis<br/>Real-time Balances & Sessions]
        F[ClickHouse<br/>OLAP Analytics & Regulatory Reports]
        G[OpenSearch<br/>Full-Text Search & Fraud Detection]
        H[ScyllaDB<br/>High-Throughput Transaction Feed]
    end
    
    subgraph "SERVING LAYER"
        I[API Gateway<br/>GraphQL/REST]
        J[Grafana<br/>Dashboards]
    end
    
    A --> C
    B --> D
    C --> E
    C --> F
    C --> G
    C --> H
    E --> I
    F --> I
    F --> J
    G --> I
    H --> I
```

---

## 2. Source of Truth Stores

### 2.1 PostgreSQL — Core Transactional Ledger

| Aspect | Specification |
|--------|---------------|
| **Role** | System of Record for all financial transactions, accounts, contracts |
| **Consistency** | Strong (ACID), Serializable isolation for ledger entries |
| **Schema** | Relational, normalized, FK constraints, CHECK constraints for Sharia rules |
| **Partitioning** | Monthly range partitions on `transactions` table |
| **Retention** | 7 years (regulatory), then archive to cold storage |
| **Backup** | Continuous WAL archiving + daily pg_basebackup |
| **RPO/RTO** | RPO < 1s (synchronous replica), RTO < 5 min |

**Key Tables:**
```sql
core.accounts           -- 100k accounts, PK=account_id
core.transactions       -- 10M+ rows, partitioned by month
core.ledger_entries     -- Double-entry, immutable append-only
core.contracts          -- Akad (contracts), append-only with versioning
```

**Sharia Compliance Features:**
- `CHECK` constraints enforcing profit-share ratios
- `jsonb` metadata for fatwa references, zakat categories
- Trigger-based validation for riba-free transactions

---

### 2.2 immudb — Tamper-Proof Audit Trail

| Aspect | Specification |
|--------|---------------|
| **Role** | Cryptographic proof of data integrity for regulators & auditors |
| **Consistency** | Strong (Merkle tree, inclusion proofs) |
| **Data Model** | Key-Value with verifiedSet/verifiedGet |
| **Stored Data** | Contract versions, critical ledger checkpoints, KYC hashes |
| **Verification** | Continuous: `verifiedGet` on read; Periodic: full tree audit |
| **Retention** | Indefinite (immutable) |

**Stored Keys:**
```
akad:{contract_id}           → Full contract JSON (all versions via history)
ledger:checkpoint:{date}     → Merkle root of daily ledger hash
kyc:hash:{customer_id}       → SHA-256 of KYC document
audit:regulator:{report_id}  → Signed regulatory submission
```

**Verification API:**
```python
# Every read includes cryptographic proof
entry = client.verifiedGet(key)
assert entry.verified == True  # Inclusion proof validated

# Historical audit
history = client.history(key)  # All versions with timestamps
```

---

## 3. Derived Stores

### 3.1 Redis — Real-Time Cache & Session Store

| Aspect | Specification |
|--------|---------------|
| **Role** | Sub-millisecond balance lookups, session management, rate limiting |
| **Data Model** | Hash (balances), Sorted Set (recent txns), String (sessions) |
| **TTL** | Balances: 5 min (refreshed on write), Sessions: 24h |
| **Eviction** | `allkeys-lru` (max 1GB) |
| **Persistence** | AOF every 1s (non-critical, rebuildable) |
| **Rebuild Source** | PostgreSQL `core.transactions` (latest per account) |

**Key Structures:**
```
# Current balance (updated via CDC on every transaction)
HSET balance:ACC000001 current_balance 125000000 last_updated "2024-01-15T10:30:00Z"

# Last 50 transactions per account (Sorted Set by timestamp ms)
ZADD txns:ACC000001 1705312200000 '{"txn_id":"TXN0000001234","amount":500000,"type":"payment"}'

# Customer session
SET session:abc123 '{"customer_id":"CUST001","accounts":["ACC000001"],"login_time":1705312200}' EX 86400
```

**Rebuild Query:**
```sql
-- Run nightly or on cache miss
SELECT account_id, balance_after, timestamp
FROM core.v_current_balances
WHERE balance_after IS NOT NULL;
```

---

### 3.2 ClickHouse — OLAP Analytics & Regulatory Reporting

| Aspect | Specification |
|--------|---------------|
| **Role** | Aggregations, time-series analytics, monthly/quarterly reports, BI |
| **Data Model** | Denormalized wide table, MergeTree, monthly partitions |
| **Compression** | ~10x (columnar, dictionary encoding) |
| **Retention** | 7 years hot, 10 years cold (S3) |
| **Materialized Views** | Pre-aggregated monthly P&L, zakat summaries, merchant analysis |
| **Rebuild Source** | PostgreSQL via Debezium CDC → Kafka → ClickHouse Kafka Engine |

**Schema:**
```sql
CREATE TABLE islamic_bank.transactions (
    txn_id String, account_id String, customer_id String,
    amount Decimal(18,2), currency FixedString(3),
    txn_type String, description String,
    timestamp DateTime64(3), merchant String,
    balance_after Decimal(18,2), contract_id String,
    entry_type String, posting_date DateTime64(3)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (account_id, timestamp);
```

**Materialized Views (Auto-maintained):**
```sql
-- Monthly P&L per account
CREATE MATERIALIZED VIEW mv_monthly_pl_per_account
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (account_id, month)
AS SELECT account_id, toStartOfMonth(timestamp) AS month,
    sumIf(amount, entry_type='credit') AS credits,
    sumIf(amount, entry_type='debit') AS debits,
    count() AS txn_count
FROM islamic_bank.transactions GROUP BY account_id, month;

-- Zakat aggregation for regulator
CREATE MATERIALIZED VIEW mv_monthly_zakat
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (month, zakat_category)
AS SELECT toStartOfMonth(timestamp) AS month,
    JSONExtractString(sharia_metadata, 'zakat_category') AS zakat_category,
    SUM(amount) AS total, COUNT() AS count, uniq(account_id) AS accounts
FROM islamic_bank.transactions WHERE txn_type='zakat'
GROUP BY month, zakat_category;
```

**Rebuild Process:**
```bash
# 1. Stop writes to ClickHouse
# 2. Truncate tables
# 3. Replay from Kafka (Debezium offset 0) OR full PostgreSQL export
# 4. Validate row counts & checksums
# 5. Resume writes
clickhouse-client --query="TRUNCATE TABLE islamic_bank.transactions"
# Kafka replay via ClickHouse Kafka Engine or clickhouse-copier
```

---

### 3.3 OpenSearch — Full-Text Search & Fraud Detection

| Aspect | Specification |
|--------|---------------|
| **Role** | Transaction description search, merchant analysis, anomaly detection |
| **Data Model** | Document per transaction, nested sharia_metadata |
| **Index Pattern** | Monthly rollover: `transactions-2024.01`, `transactions-2024.02` |
| **Analyzers** | Indonesian (for zakat, sharia terms), Standard (general) |
| **Retention** | 3 years hot, 7 years warm (frozen indices) |
| **Rebuild Source** | PostgreSQL via Debezium CDC → Kafka → OpenSearch Sink Connector |

**Index Mapping:**
```json
{
  "mappings": {
    "properties": {
      "txn_id": { "type": "keyword" },
      "account_id": { "type": "keyword" },
      "customer_id": { "type": "keyword" },
      "amount": { "type": "scaled_float", "scaling_factor": 100 },
      "currency": { "type": "keyword" },
      "txn_type": { "type": "keyword" },
      "description": { 
        "type": "text", 
        "analyzer": "indonesian",
        "fields": { "keyword": { "type": "keyword" } }
      },
      "timestamp": { "type": "date" },
      "merchant": { "type": "keyword" },
      "sharia_metadata": {
        "type": "object",
        "properties": {
          "zakat_category": { "type": "keyword" },
          "fatwa_ref": { "type": "keyword" },
          "contract_id": { "type": "keyword" },
          "profit_share_pct": { "type": "integer" }
        }
      }
    }
  },
  "settings": {
    "analysis": {
      "analyzer": {
        "indonesian": { "type": "custom", "tokenizer": "standard", "filter": ["lowercase", "indonesian_stop", "indonesian_stemmer"] }
      }
    },
    "index.lifecycle.name": "transactions-ilm-policy"
  }
}
```

**Key Queries:**
```json
// Pattern 4: Description contains "zakat"
GET transactions-*/_search
{
  "size": 0,
  "query": {
    "match": { "description": { "query": "zakat", "analyzer": "indonesian" }}
  }
}

// Fraud detection: Unusual amount for account
GET transactions-*/_search
{
  "query": {
    "bool": {
      "filter": { "term": { "account_id": "ACC000001" }},
      "must": { "range": { "amount": { "gt": 100000000 }}}
    }
  }
}
```

**Rebuild Process:**
```bash
# Via Debezium OpenSearch Sink Connector
# 1. Delete index: DELETE /transactions-*
# 2. Reset connector offset to 0
# 3. Restart connector - replays from PostgreSQL WAL
# 4. Monitor: GET /_cat/indices/transactions-*?v
```

---

### 3.4 ScyllaDB — High-Throughput Transaction Feed

| Aspect | Specification |
|--------|---------------|
| **Role** | Mobile app transaction feed, real-time notifications, high-write throughput |
| **Data Model** | Wide partitions by account_id, clustering by timestamp DESC |
| **Consistency** | QUORUM writes, LOCAL_ONE reads (AP mode) |
| **Compaction** | TimeWindowCompactionStrategy (TWCS) for time-series |
| **Retention** | 2 years (mobile feed), TTL auto-expiry |
| **Rebuild Source** | PostgreSQL via Debezium CDC → Kafka → ScyllaDB Sink |

**Schema:**
```cql
CREATE KEYSPACE islamic_bank WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE islamic_bank.account_txns (
    account_id text,
    txn_time timestamp,
    txn_id text,
    amount decimal,
    currency text,
    txn_type text,
    description text,
    merchant text,
    balance_after decimal,
    PRIMARY KEY (account_id, txn_time, txn_id)
) WITH CLUSTERING ORDER BY (txn_time DESC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy'}
  AND default_time_to_live = 63072000;  -- 2 years TTL
```

**Access Pattern:**
```cql
-- Last 50 transactions for mobile feed (single partition read)
SELECT * FROM islamic_bank.account_txns 
WHERE account_id = 'ACC000001' LIMIT 50;
```

**Rebuild Process:**
```bash
# 1. Truncate table
TRUNCATE islamic_bank.account_txns;

# 2. Bulk load from Kafka (using DSBulk or custom consumer)
dsbulk load -url kafka://transactions-topic -k islamic_bank -t account_txns

# 3. Validate
SELECT COUNT(*) FROM islamic_bank.account_txns;
```

---

## 4. Change Data Capture (CDC) Pipeline

```mermaid
flowchart LR
    PG[PostgreSQL<br/>WAL] --> DEBEZIUM[Debezium<br/>PostgreSQL Connector]
    DEBEZIUM --> KAFKA[Kafka Topics]
    KAFKA --> REDIS[Redis<br/>Cache Updater]
    KAFKA --> CH[ClickHouse<br/>Kafka Engine]
    KAFKA --> OS[OpenSearch<br/>Sink Connector]
    KAFKA --> SCYLLA[ScyllaDB<br/>Sink Connector]
```

### 4.1 Debezium Connector Config
```json
{
  "name": "islamic-bank-postgres-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "debezium",
    "database.dbname": "islamic_bank",
    "database.server.name": "islamicbank",
    "table.include.list": "core.transactions,core.accounts,core.ledger_entries,core.contracts",
    "plugin.name": "pgoutput",
    "publication.name": "dbz_publication",
    "slot.name": "debezium_slot",
    "transforms": "unwrap,addMetadata",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.addMetadata.type": "org.apache.kafka.connect.transforms.InsertField$Value",
    "transforms.addMetadata.static.field": "source_system",
    "transforms.addMetadata.static.value": "postgresql-core"
  }
}
```

### 4.2 Kafka Topics
| Topic | Partitions | Retention | Consumers |
|-------|------------|-----------|-----------|
| `islamicbank.core.transactions` | 24 | 7 days | ClickHouse, OpenSearch, ScyllaDB, Redis |
| `islamicbank.core.accounts` | 6 | 7 days | Redis, ClickHouse |
| `islamicbank.core.contracts` | 3 | 30 days | OpenSearch, immudb sync |

---

## 5. Derived Store Rebuild Procedures

### 5.1 Rebuild Triggers
| Trigger | Action |
|---------|--------|
| Data corruption detected | Full rebuild from source |
| Schema migration | Selective rebuild of affected store |
| New derived store added | Initial build from source |
| Regulatory audit request | Point-in-time rebuild |
| Disaster recovery (RTO) | Parallel rebuild of all derived stores |

### 5.2 Rebuild Orchestration (Runbook)

```bash
#!/bin/bash
# rebuild-derived-stores.sh
# Usage: ./rebuild-derived-stores.sh [all|redis|clickhouse|opensearch|scylla] [--point-in-time TIMESTAMP]

set -euo pipefail

TARGET=${1:-all}
PIT=${2:-}  # Point-in-time timestamp for PITR

LOG_FILE="/var/log/rebuild-$(date +%Y%m%d-%H%M%S).log"

rebuild_redis() {
    echo "[$(date)] Rebuilding Redis..." | tee -a $LOG_FILE
    
    # 1. Flush Redis (keep structure)
    redis-cli FLUSHDB
    
    # 2. Load current balances from PostgreSQL
    psql -h postgres -U bench -d islamic_bank -c "
        COPY (
            SELECT account_id, balance_after, timestamp
            FROM core.v_current_balances
        ) TO STDOUT WITH CSV HEADER
    " | while IFS=',' read -r acc bal ts; do
        redis-cli HSET "balance:$acc" current_balance "$bal" last_updated "$ts"
    done
    
    # 3. Load last 50 transactions per account
    psql -h postgres -U bench -d islamic_bank -c "
        SELECT account_id, txn_id, amount, txn_type, 
               EXTRACT(EPOCH FROM timestamp)*1000 as ts_ms
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY timestamp DESC) as rn
            FROM core.transactions
        ) t WHERE rn <= 50
        ORDER BY account_id, timestamp DESC
    " | while IFS='|' read -r acc txn_id amount type ts; do
        redis-cli ZADD "txns:$acc" "$ts" "{\"txn_id\":\"$txn_id\",\"amount\":$amount,\"type\":\"$type\"}"
    done
    
    echo "[$(date)] Redis rebuild complete" | tee -a $LOG_FILE
}

rebuild_clickhouse() {
    echo "[$(date)] Rebuilding ClickHouse..." | tee -a $LOG_FILE
    
    # 1. Truncate (keep MV definitions)
    clickhouse-client --query="TRUNCATE TABLE islamic_bank.transactions"
    clickhouse-client --query="TRUNCATE TABLE islamic_bank.accounts"
    clickhouse-client --query="TRUNCATE TABLE islamic_bank.contracts"
    
    # 2. Bulk load from PostgreSQL (using clickhouse-copier or direct INSERT)
    # Option A: clickhouse-copier (recommended for large datasets)
    clickhouse-copier --config copier-config.xml --task-path /copier-tasks
    
    # Option B: Direct INSERT via PostgreSQL engine table
    clickhouse-client --query="
        INSERT INTO islamic_bank.transactions
        SELECT txn_id, account_id, customer_id, amount, currency, txn_type,
               description, timestamp, merchant, balance_after,
               sharia_metadata, contract_id, entry_type, posting_date
        FROM postgresql('postgres:5432', 'islamic_bank', 'core.transactions', 'bench', 'bench')
    "
    
    # 3. Wait for MVs to populate
    sleep 30
    
    # 4. Validate
    PG_COUNT=$(psql -h postgres -U bench -d islamic_bank -t -c "SELECT COUNT(*) FROM core.transactions")
    CH_COUNT=$(clickhouse-client --query="SELECT COUNT() FROM islamic_bank.transactions")
    
    if [ "$PG_COUNT" -eq "$CH_COUNT" ]; then
        echo "[$(date)] ClickHouse rebuild validated: $CH_COUNT rows" | tee -a $LOG_FILE
    else
        echo "[$(date)] ERROR: Row count mismatch! PG=$PG_COUNT CH=$CH_COUNT" | tee -a $LOG_FILE
        exit 1
    fi
}

rebuild_opensearch() {
    echo "[$(date)] Rebuilding OpenSearch..." | tee -a $LOG_FILE
    
    # 1. Delete all transaction indices
    curl -X DELETE "localhost:9200/transactions-*"
    
    # 2. Reset Debezium OpenSearch Sink Connector offset
    curl -X PUT "localhost:8083/connectors/opensearch-sink/config" -H "Content-Type: application/json" -d '{
        "connector.class": "io.debezium.connector.opensearch.OpenSearchSinkConnector",
        "topics": "islamicbank.core.transactions",
        "connection.url": "http://opensearch:9200",
        "key.ignore": "true",
        "schema.ignore": "true",
        "offset.reset": "earliest"
    }'
    
    # 3. Restart connector
    curl -X POST "localhost:8083/connectors/opensearch-sink/restart"
    
    # 4. Monitor progress
    while true; do
        COUNT=$(curl -s "localhost:9200/transactions-*/_count" | jq -r '.count')
        echo "[$(date)] OpenSearch indexed: $COUNT documents"
        if [ "$COUNT" -ge "$PG_COUNT" ]; then break; fi
        sleep 10
    done
    
    echo "[$(date)] OpenSearch rebuild complete" | tee -a $LOG_FILE
}

rebuild_scylla() {
    echo "[$(date)] Rebuilding ScyllaDB..." | tee -a $LOG_FILE
    
    # 1. Truncate
    cqlsh -e "TRUNCATE islamic_bank.account_txns;"
    
    # 2. Bulk load via DSBulk from Kafka
    dsbulk load \
        -url "kafka://islamicbank.core.transactions?bootstrap.servers=kafka:9092" \
        -k islamic_bank -t account_txns \
        -m "0=txn_id,1=account_id,2=amount,3=currency,4=txn_type,5=description,6=timestamp,7=merchant,8=balance_after" \
        --connector.kafka.offset.reset earliest \
        --executor.maxPerSecond 10000
    
    # 3. Validate
    SCYLLA_COUNT=$(cqlsh -e "SELECT COUNT(*) FROM islamic_bank.account_txns;" | tail -1)
    echo "[$(date)] ScyllaDB rebuild complete: $SCYLLA_COUNT rows" | tee -a $LOG_FILE
}

# Main execution
case $TARGET in
    all)
        rebuild_redis
        rebuild_clickhouse
        rebuild_opensearch
        rebuild_scylla
        ;;
    redis) rebuild_redis ;;
    clickhouse) rebuild_clickhouse ;;
    opensearch) rebuild_opensearch ;;
    scylla) rebuild_scylla ;;
    *) echo "Unknown target: $TARGET"; exit 1 ;;
esac

echo "[$(date)] All rebuilds completed successfully" | tee -a $LOG_FILE
```

### 5.3 Validation Checklist (Post-Rebuild)

| Check | Redis | ClickHouse | OpenSearch | ScyllaDB |
|-------|-------|------------|------------|----------|
| Row count matches PostgreSQL | ✅ | ✅ | ✅ | ✅ |
| Checksum validation (sample) | ✅ | ✅ | ✅ | ✅ |
| Query latency baseline | < 1ms | < 100ms | < 200ms | < 5ms |
| Index/partition health | N/A | ✅ | ✅ | ✅ |
| TTL/compaction working | ✅ | N/A | ✅ | ✅ |

---

## 6. Data Contracts (Schema Evolution)

### 6.1 Transaction Event (Avro/Protobuf)

```protobuf
// transaction_event.proto
syntax = "proto3";

package islamicbank.events;

message TransactionEvent {
  string event_id = 1;           // UUID
  string event_type = 2;         // INSERT, UPDATE, DELETE
  string source_table = 3;       // core.transactions
  int64 timestamp_ms = 4;        // Event timestamp
  
  // Payload
  string txn_id = 10;
  string account_id = 11;
  string customer_id = 12;
  int64 amount_cents = 13;       // Signed: +credit, -debit
  string currency = 14;
  string txn_type = 15;
  string description = 16;
  int64 txn_timestamp_ms = 17;
  string merchant = 18;
  int64 balance_after_cents = 19;
  string contract_id = 20;
  string entry_type = 21;        // debit, credit
  int64 posting_timestamp_ms = 22;
  
  // Sharia metadata
  map<string, string> sharia_metadata = 30;  // zakat_category, fatwa_ref, etc.
  
  // Audit
  string triggered_by = 40;      // user_id or system
  string correlation_id = 41;    // For distributed tracing
}
```

### 6.2 Schema Registry Rules
- **Compatibility**: `BACKWARD` (consumers can read old/new)
- **Required fields**: Never remove, only add optional
- **Enums**: Append only, never reorder
- **Numeric precision**: Fixed (cents-based, no float)

---

## 7. Disaster Recovery Scenarios

### 7.1 Scenario: PostgreSQL Primary Failure
| Step | Action | Time |
|------|--------|------|
| 1 | Promote synchronous replica | < 30s |
| 2 | Update DNS/connection strings | < 1min |
| 3 | Verify Debezium replication slot | < 2min |
| 4 | Resume CDC pipeline | < 5min |
| **Total RTO** | | **< 10min** |

### 7.2 Scenario: Derived Store Corruption (e.g., ClickHouse)
| Step | Action | Time |
|------|--------|------|
| 1 | Isolate corrupted store | < 1min |
| 2 | Trigger rebuild from Kafka (offset 0) | 5-30min |
| 3 | Validate row counts & checksums | < 5min |
| 4 | Switch traffic | < 1min |
| **Total RTO** | | **< 45min** |

### 7.3 Scenario: Complete Data Center Loss
| Step | Action | Time |
|------|--------|------|
| 1 | Provision infrastructure (IaC) | 15min |
| 2 | Restore PostgreSQL from WAL-G/S3 | 30min |
| 3 | Restore immudb from backup | 10min |
| 4 | Rebuild all derived stores in parallel | 45min |
| **Total RTO** | | **~2 hours** |

---

## 8. Monitoring & Alerting

### 8.1 Key Metrics

| Store | Critical Metrics | Alert Threshold |
|-------|------------------|-----------------|
| PostgreSQL | `pg_replication_lag`, `xact_commit_rate`, `deadlocks` | Lag > 1s, Deadlocks > 10/min |
| immudb | `verified_get_failures`, `root_mismatch` | Any failure = P0 |
| Redis | `used_memory_pct`, `keyspace_hit_ratio`, `evicted_keys` | Memory > 85%, Hit ratio < 90% |
| ClickHouse | `merge_queue_size`, `replicated_fetch_latency`, `query_latency_p99` | Merge queue > 100, P99 > 5s |
| OpenSearch | `cluster_status`, `indexing_latency`, `search_latency_p99` | Status != green, P99 > 3s |
| ScyllaDB | `compaction_pending`, `read_latency_p99`, `hints_pending` | Compaction > 50, P99 > 100ms |

### 8.2 Data Quality Checks (Hourly)
```sql
-- PostgreSQL → ClickHouse consistency
SELECT 'transactions' AS table, COUNT(*) AS pg_count FROM core.transactions
UNION ALL
SELECT 'transactions', count() FROM islamic_bank.transactions;

-- Balance consistency (Redis vs PostgreSQL)
-- Sample 1000 accounts, compare Redis HGET vs PG latest transaction
```

---

## 9. Cost Optimization

| Store | Monthly Estimate (10M txns) | Optimization |
|-------|----------------------------|--------------|
| PostgreSQL (2-node HA) | $800 | Reserved instances, read replicas for analytics |
| immudb (single) | $150 | Minimal resources, append-only |
| Redis (1-node, 1GB) | $100 | LRU eviction, TTL on all keys |
| ClickHouse (3-node) | $1,200 | Columnar compression, TTL for cold data |
| OpenSearch (3-node) | $1,500 | ILM policy, frozen indices for >1yr |
| ScyllaDB (3-node) | $1,000 | TWCS compaction, TTL auto-expiry |
| Kafka (3-node) | $600 | Tiered storage, 7-day retention |
| **Total** | **~$5,350/mo** | |

---

## 10. Migration Strategy (Greenfield → Polyglot)

### Phase 1: Foundation (Week 1-2)
- [ ] PostgreSQL + immudb deployed
- [ ] Core schema loaded
- [ ] Debezium CDC configured
- [ ] Kafka cluster running

### Phase 2: Derived Stores (Week 3-4)
- [ ] Redis cache layer (balances + recent txns)
- [ ] ClickHouse with MVs for regulatory reports
- [ ] OpenSearch with Indonesian analyzer
- [ ] ScyllaDB for mobile feed

### Phase 3: Validation (Week 5)
- [ ] End-to-end data flow tested
- [ ] Rebuild procedures documented & tested
- [ ] Benchmark baseline established (Task 3)
- [ ] Chaos engineering: kill each derived store, verify rebuild

### Phase 4: Production Cutover (Week 6)
- [ ] Dual-write period (2 weeks)
- [ ] Data consistency verification
- [ ] Traffic shift to polyglot reads
- [ ] Legacy decommission

---

## Appendix A: Technology Decision Matrix

| Requirement | PostgreSQL | immudb | Redis | ClickHouse | OpenSearch | ScyllaDB |
|-------------|------------|--------|-------|------------|------------|----------|
| ACID Transactions | ✅ | ✅ | ❌ | ❌ | ❌ | ⚠️ (LWT) |
| Immutable Audit | ❌ | ✅ | ❌ | ❌ | ❌ | ❌ |
| Point Lookup (ms) | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ |
| Range Scan | ✅ | ❌ | ✅ | ✅ | ✅ | ✅ |
| Aggregation (OLAP) | ⚠️ | ❌ | ❌ | ✅ | ✅ | ❌ |
| Full-Text Search | ✅ (GIN) | ❌ | ❌ | ❌ | ✅ | ❌ |
| High Write Throughput | ⚠️ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Time-Series Optimized | ✅ (partitions) | ❌ | ✅ (streams) | ✅ | ✅ | ✅ (TWCS) |
| Regulatory Compliance | ✅ | ✅ | ❌ | ✅ | ⚠️ | ⚠️ |
| Rebuildable | N/A (Source) | N/A (Source) | ✅ | ✅ | ✅ | ✅ |

---

## Appendix B: Rebuild Time Estimates (10M Transactions)

| Store | Full Rebuild Time | Incremental (1hr) | Parallelizable |
|-------|-------------------|-------------------|----------------|
| Redis | 5 min | 30 sec | ✅ |
| ClickHouse | 25 min | 2 min | ✅ |
| OpenSearch | 35 min | 3 min | ✅ |
| ScyllaDB | 20 min | 1 min | ✅ |
| **Total (parallel)** | **~35 min** | **~3 min** | |

---

*End of Document*