# Polyglot Persistence Design for Digital Islamic Bank

**Version**: 1.0  
**Date**: December 2024  
**Author**: Abdullah  
**Classification**: Architecture Decision Record

---

## 1. Executive Summary

This document defines the polyglot persistence architecture for a digital Islamic bank serving Indonesian customers. The architecture separates **Source of Truth** stores (immutable, auditable, regulatory-compliant) from **Derived Stores** (rebuildable, purpose-optimized for specific access patterns).

**Core Principle**: *No single database excels at all access patterns. The right tool for each job, with guaranteed rebuildability.*

---

## 2. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SOURCE OF TRUTH (Immutable)                         │
│  ┌──────────────────────────┐         ┌────────────────────────────────┐   │
│  │      PostgreSQL 16       │         │           immudb               │   │
│  │  • Core Ledger (ACID)    │         │  • Tamper-Proof Contracts      │   │
│  │  • Accounts, Txns, KYC   │         │  • Merkle Tree Verification    │   │
│  │  • Sharia Constraints    │         │  • Audit Trail (Regulatory)    │   │
│  └───────────┬───────────────┘         └────────────────────────────────┘   │
│              │ CDC (Debezium)                                                 │
│              ▼                                                                 │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                    Apache Kafka (Change Log)                        │    │
│  │  islamicbank.core.transactions  •  islamicbank.core.accounts       │    │
│  │  islamicbank.core.contracts  •  islamicbank.core.ledger_entries    │    │
│  └────────────────────────────┬────────────────────────────────────────┘    │
│                               │                                             │
│        ┌──────────────────────┼──────────────────────┐                     │
│        ▼                      ▼                      ▼                      │
│ ┌─────────────┐      ┌───────────────┐      ┌───────────────┐              │
│ │    Redis    │      │  ClickHouse   │      │  OpenSearch   │              │
│ │  (Cache)    │      │   (OLAP)      │      │  (Search)     │              │
│ │ • Balances  │      │ • Monthly P&L │      │ • Full-Text   │              │
│ │ • Sessions  │      │ • Zakat Agg   │      │ • Fraud Detect│              │
│ │ • Rate Limit│      │ • Reg Reports │      │ • Merchants   │              │
│ └──────┬──────┘      └───────┬───────┘      └───────┬───────┘              │
│        │                     │                      │                       │
│        └─────────────────────┼──────────────────────┘                       │
│                              ▼                                               │
│                   ┌─────────────────────┐                                   │
│                   │      ScyllaDB       │                                   │
│                   │   (Transaction Feed)│                                   │
│                   │ • Last 50 txns/acct │                                   │
│                   │ • Mobile App Feed   │                                   │
│                   └─────────────────────┘                                   │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Source of Truth Stores

### 3.1 PostgreSQL 16 — Core Transactional Ledger

| Attribute | Specification |
|-----------|---------------|
| **Role** | System of Record for all financial data |
| **Consistency** | Strong (ACID), Serializable isolation for ledger |
| **Schema** | Normalized, FK constraints, CHECK for Sharia rules |
| **Partitioning** | Monthly range partitions on `transactions` |
| **Retention** | 7 years hot, then archive to S3/Glacier |
| **HA** | Patroni + synchronous replica (RPO < 1s) |
| **Backup** | WAL-G continuous + daily pg_basebackup |

**Key Tables:**
```sql
core.accounts           -- 100k accounts, PK=account_id
core.transactions       -- 10M+ rows, partitioned by month
core.ledger_entries     -- Double-entry, immutable append-only
core.contracts          -- Akad versions, append-only
```

**Sharia Compliance Features:**
- `CHECK` constraints enforcing profit-share ratios (e.g., mudharabah 60/40 max)
- `jsonb` metadata for fatwa references, zakat categories
- Trigger-based validation preventing riba transactions

---

### 3.2 immudb — Tamper-Proof Audit Trail

| Attribute | Specification |
|-----------|---------------|
| **Role** | Cryptographic proof of data integrity for regulators |
| **Consistency** | Strong (Merkle tree, inclusion proofs on every read) |
| **Data Model** | Key-Value with `verifiedSet`/`verifiedGet` |
| **Stored Data** | Contract versions, ledger checkpoints, KYC hashes |
| **Verification** | Continuous: `verifiedGet` on read; Periodic: full tree audit |
| **Retention** | Indefinite (immutable) |

**Stored Keys:**
```
akad:{contract_id}           → Full contract JSON (all versions via history)
ledger:checkpoint:{date}     → Merkle root of daily ledger hash
kyc:hash:{customer_id}       → SHA-256 of KYC document
audit:regulator:{report_id}  → Signed regulatory submission
```

**API Guarantees:**
```python
# Every read includes cryptographic proof
entry = client.verifiedGet(key)
assert entry.verified == True  # Inclusion proof validated

# Historical audit
history = client.history(key)  # All versions with timestamps
```

---

## 4. Derived Stores (Rebuildable)

### 4.1 Redis 7 — Real-Time Cache & Session Store

| Attribute | Specification |
|-----------|---------------|
| **Role** | Sub-ms balance lookups, session management, rate limiting |
| **Data Model** | Hash (balances), Sorted Set (recent txns), String (sessions) |
| **TTL** | Balances: 5 min (refreshed on write), Sessions: 24h |
| **Eviction** | `allkeys-lru` (max 1GB) |
| **Persistence** | AOF every 1s (non-critical, rebuildable) |
| **Rebuild Source** | PostgreSQL `core.v_current_balances` + recent transactions |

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

### 4.2 ClickHouse 24.3 — OLAP Analytics & Regulatory Reporting

| Attribute | Specification |
|-----------|---------------|
| **Role** | Aggregations, time-series analytics, monthly/quarterly reports |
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

---

### 4.3 OpenSearch 2.11 — Full-Text Search & Fraud Detection

| Attribute | Specification |
|-----------|---------------|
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
      "amount": { "type": "scaled_float", "scaling_factor": 100 },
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
        "indonesian": { 
          "type": "custom", 
          "tokenizer": "standard", 
          "filter": ["lowercase", "indonesian_stop", "indonesian_stemmer"] 
        }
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

---

### 4.4 ScyllaDB 5.4 — High-Throughput Transaction Feed

| Attribute | Specification |
|-----------|---------------|
| **Role** | Mobile app transaction feed, real-time notifications |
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
    entry_type text,
    posting_date timestamp,
    PRIMARY KEY (account_id, txn_time, txn_id)
) WITH CLUSTERING ORDER BY (txn_time DESC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy'}
  AND default_time_to_live = 63072000;
```

**Access Pattern (Single Partition Read):**
```cql
-- Last 50 transactions for mobile feed
SELECT * FROM islamic_bank.account_txns 
WHERE account_id = 'ACC000001' LIMIT 50;
```

---

## 5. Change Data Capture (CDC) Pipeline

```mermaid
flowchart LR
    PG[PostgreSQL<br/>WAL] --> DEBEZIUM[Debezium<br/>PostgreSQL Connector]
    DEBEZIUM --> KAFKA[Kafka Topics]
    KAFKA --> REDIS[Redis<br/>Cache Updater]
    KAFKA --> CH[ClickHouse<br/>Kafka Engine]
    KAFKA --> OS[OpenSearch<br/>Sink Connector]
    KAFKA --> SCYLLA[ScyllaDB<br/>Sink Connector]
```

### 5.1 Debezium Source Connector Config
```json
{
  "name": "postgres-source",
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
    "transforms": "unwrap,addMetadata,route",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.addMetadata.type": "org.apache.kafka.connect.transforms.InsertField$Value",
    "transforms.addMetadata.static.field": "source_system",
    "transforms.addMetadata.static.value": "postgresql-core",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "islamicbank\\.core\\.(.*)",
    "transforms.route.replacement": "$1",
    "topic.prefix": "islamicbank",
    "topic.creation.default.partitions": 24,
    "snapshot.mode": "initial"
  }
}
```

### 5.2 Kafka Topics
| Topic | Partitions | Retention | Consumers |
|-------|------------|-----------|-----------|
| `islamicbank.transactions` | 24 | 7 days | ClickHouse, OpenSearch, ScyllaDB, Redis |
| `islamicbank.accounts` | 6 | 7 days | Redis, ClickHouse |
| `islamicbank.contracts` | 3 | 30 days | OpenSearch, immudb sync |

---

## 6. Data Contracts (Schema Evolution)

### 6.1 Transaction Event (Protobuf)
```protobuf
syntax = "proto3";
package islamicbank.events;

message TransactionEvent {
  string event_id = 1;
  EventType event_type = 2;
  string source_table = 3;
  int64 timestamp_ms = 4;
  TransactionPayload payload = 10;
  TransactionPayload before_payload = 11;
  string triggered_by = 20;
  string correlation_id = 21;
  map<string, string> metadata = 22;
}

message TransactionPayload {
  string txn_id = 1;
  string account_id = 2;
  string customer_id = 3;
  int64 amount_cents = 4;       // Signed: +credit, -debit
  string currency = 5;
  TxnType txn_type = 6;
  string description = 7;
  int64 txn_timestamp_ms = 8;
  string merchant = 9;
  int64 balance_after_cents = 10;
  string reference_txn_id = 11;
  string contract_id = 12;
  EntryType entry_type = 13;
  int64 posting_timestamp_ms = 14;
  map<string, string> sharia_metadata = 15;
}
```

### 6.2 Schema Evolution Rules
- **Compatibility Mode**: `BACKWARD` (consumers read old + new)
- **Field Numbers**: Never reuse; mark deleted as `reserved`
- **Enums**: Append only, never reorder
- **Required Fields**: Proto3 has none — all optional with defaults

---

## 7. Derived Store Rebuild Procedures

### 7.1 Rebuild Triggers
| Trigger | Action |
|---------|--------|
| Data corruption detected | Full rebuild from source |
| Schema migration | Selective rebuild of affected store |
| New derived store added | Initial build from source |
| Regulatory audit request | Point-in-time rebuild |
| Disaster recovery (RTO) | Parallel rebuild of all derived stores |

### 7.2 Rebuild Time Estimates (10M Transactions)

| Store | Full Rebuild | Incremental (1hr) | Parallelizable |
|-------|--------------|-------------------|----------------|
| Redis | 5 min | 30 sec | ✅ |
| ClickHouse | 25 min | 2 min | ✅ |
| OpenSearch | 35 min | 3 min | ✅ |
| ScyllaDB | 20 min | 1 min | ✅ |
| **Total (parallel)** | **~35 min** | **~3 min** | |

### 7.3 Validation Checklist (Post-Rebuild)

| Check | Redis | ClickHouse | OpenSearch | ScyllaDB |
|-------|-------|------------|------------|----------|
| Row count matches PostgreSQL | ✅ | ✅ | ✅ | ✅ |
| Checksum validation (sample) | ✅ | ✅ | ✅ | ✅ |
| Query latency baseline | < 1ms | < 100ms | < 200ms | < 5ms |
| Index/partition health | N/A | ✅ | ✅ | ✅ |
| TTL/compaction working | ✅ | N/A | ✅ | ✅ |

---

## 8. Disaster Recovery Scenarios

### 8.1 PostgreSQL Primary Failure
| Step | Action | Time |
|------|--------|------|
| 1 | Promote synchronous replica | < 30s |
| 2 | Update DNS/connection strings | < 1min |
| 3 | Verify Debezium replication slot | < 2min |
| 4 | Resume CDC pipeline | < 5min |
| **Total RTO** | | **< 10min** |

### 8.2 Derived Store Corruption (e.g., ClickHouse)
| Step | Action | Time |
|------|--------|------|
| 1 | Isolate corrupted store | < 1min |
| 2 | Trigger rebuild from Kafka (offset 0) | 5-30min |
| 3 | Validate row counts & checksums | < 5min |
| 4 | Switch traffic | < 1min |
| **Total RTO** | | **< 45min** |

### 8.3 Complete Data Center Loss
| Step | Action | Time |
|------|--------|------|
| 1 | Provision infrastructure (IaC) | 15min |
| 2 | Restore PostgreSQL from WAL-G/S3 | 30min |
| 3 | Restore immudb from backup | 10min |
| 4 | Rebuild all derived stores in parallel | 45min |
| **Total RTO** | | **~2 hours** |

---

## 9. Monitoring & Alerting

### 9.1 Key Metrics

| Store | Critical Metrics | Alert Threshold |
|-------|------------------|-----------------|
| PostgreSQL | `pg_replication_lag`, `xact_commit_rate`, `deadlocks` | Lag > 1s, Deadlocks > 10/min |
| immudb | `verified_get_failures`, `root_mismatch` | Any failure = P0 |
| Redis | `used_memory_pct`, `keyspace_hit_ratio`, `evicted_keys` | Memory > 85%, Hit ratio < 90% |
| ClickHouse | `merge_queue_size`, `replicated_fetch_latency`, `query_latency_p99` | Merge queue > 100, P99 > 5s |
| OpenSearch | `cluster_status`, `indexing_latency`, `search_latency_p99` | Status != green, P99 > 3s |
| ScyllaDB | `compaction_pending`, `read_latency_p99`, `hints_pending` | Compaction > 50, P99 > 100ms |

### 9.2 Data Quality Checks (Hourly)
```sql
-- PostgreSQL → ClickHouse consistency
SELECT 'transactions' AS table, COUNT(*) AS pg_count FROM core.transactions
UNION ALL
SELECT 'transactions', count() FROM islamic_bank.transactions;

-- Balance consistency (Redis vs PostgreSQL)
-- Sample 1000 accounts, compare Redis HGET vs PG latest transaction
```

---

## 10. Cost Optimization (Monthly Estimate)

| Store | Configuration | Monthly Cost | Optimization |
|-------|---------------|--------------|--------------|
| PostgreSQL | 2-node HA (8 vCPU, 32GB) | $800 | Reserved instances, read replicas |
| immudb | Single node (4 vCPU, 8GB) | $150 | Minimal resources |
| Redis | 1-node, 1GB (cache) | $100 | LRU eviction, TTL on all keys |
| ClickHouse | 3-node (16 vCPU, 64GB) | $1,200 | Columnar compression, TTL for cold |
| OpenSearch | 3-node (8 vCPU, 32GB) | $1,500 | ILM policy, frozen indices >1yr |
| ScyllaDB | 3-node (16 vCPU, 64GB) | $1,000 | TWCS compaction, TTL auto-expiry |
| Kafka | 3-node (8 vCPU, 16GB) | $600 | Tiered storage, 7-day retention |
| **Total** | | **~$5,350/mo** | |

---

## 11. Unreasonable Pair Summary

| Store | Pattern | Reason |
|-------|---------|--------|
| **Redis** | Aggregation | No aggregation engine; requires Lua full-scan O(N) |
| **Redis** | Full-Text | No inverted index (needs RedisSearch module) |
| **ScyllaDB** | Full-Text | No full-text search (SASI deprecated) |
| **ClickHouse** | Point Lookup | Columnar; scans parts even with PK |
| **OpenSearch** | Point Lookup | Document model; not optimized for ACID reads |

---

## Appendix A: Repository Structure

```
islamic-bank-labs/
├── task1-hashchain/          # Hash chain + immudb demo
├── task2-5dbs/               # 5 DBs + data generator
├── task3-benchmark/          # Benchmark framework
├── task4-polyglot/           # Architecture + rebuild scripts + schemas
├── task5-notes/              # Kleppmann Ch 3/6 + DS P7 notes
└── task6-midterm/            # Full pipeline (API, Grafana, k6)
    ├── api/                  # FastAPI with 4 patterns
    ├── dashboard/            # Grafana provisioning + dashboards
    ├── bench/                # k6 load test
    ├── data-gen/             # Containerized generator
    └── docs/                 # Design doc + P08 checklist
```

**GitHub**: https://github.com/STMIK-Tazkia/uts-update-1/tree/main/Abdullah/islamic-bank-labs

---

*End of Document*