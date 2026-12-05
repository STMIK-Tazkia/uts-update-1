# Polyglot Persistence Design for Digital Islamic Bank

**Version**: 1.1  
**Date**: 6 December 2026  
**Author**: Abdullah  
**Classification**: Architecture Decision Record  
**Measured validation**: `LAB_REPORT.md` (same repository)

---

## 1. Executive Summary

This document defines the polyglot persistence architecture for a digital Islamic bank serving Indonesian customers. The architecture separates **Source of Truth** stores (immutable, auditable, regulatory-compliant) from **Derived Stores** (rebuildable, purpose-optimized for specific access patterns).

**Core Principle**: *No single database excels at all access patterns. The right tool for each job, with guaranteed rebuildability.*

---

## 2. Architecture Overview

![Polyglot persistence architecture](reports/assets/architecture.png)

*Figure 1 — Source-of-truth stores (PostgreSQL and immudb), the Debezium/Kafka change log, and the four rebuildable serving stores. Solid arrows are the write/CDC path; the dashed arrow is the contract-audit path.*

The architecture separates two concerns that are often conflated:

1. **Correctness and evidence.** PostgreSQL owns the ledger, accounts, contracts and Sharia constraints. immudb owns cryptographic evidence for contract versions, KYC document hashes and periodic ledger checkpoints. Neither is a cache; losing either is a data-loss event.
2. **Query shape and scale.** Redis, ScyllaDB, ClickHouse and OpenSearch are projections. They may contain only a subset of the ledger (Redis keeps the hot 50 transactions per account), and every one of them can be rebuilt from PostgreSQL + Kafka without changing the source of truth.

The pattern router in the API layer is deliberately explicit: a balance read does not accidentally hit OpenSearch, and a text search does not scan ClickHouse. The routing table is part of the API contract, not an afterthought in a generic repository layer.

A second diagram in `LAB_REPORT.md` maps each access pattern to its primary and fallback store using the measured P99 values from the lab run.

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

The lab measured Redis 5.0.14.1, the Windows port available on the test host; the production design targets Redis 7. The data structures and access paths in this section are unchanged between the two versions.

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

### 4.2 ClickHouse 24.3 LTS — OLAP Analytics & Regulatory Reporting

| Attribute | Specification |
|-----------|---------------|
| **Role** | Aggregations, time-series analytics, monthly/quarterly reports |
| **Data Model** | Denormalized wide table, MergeTree, monthly partitions |
| **Compression** | Typically 5–10× depending on column cardinality (columnar + dictionary encoding) |
| **Retention** | 7 years hot, 10 years cold (S3) |
| **Materialized Views** | Pre-aggregated monthly totals, zakat summaries, daily volume |
| **Rebuild Source** | PostgreSQL via Debezium CDC → Kafka → ClickHouse Kafka Engine |

The lab implementation was measured on a ClickHouse 26.12 dev build because that was the build available for WSL2; the schema below is the same schema used by `task2-5dbs/init-clickhouse.sql`, including `reference_txn_id` and `sharia_metadata`.

**Schema:**
```sql
CREATE TABLE islamic_bank.transactions (
    txn_id String, account_id String, customer_id String,
    amount Decimal(18,2), currency FixedString(3),
    txn_type String, description String,
    timestamp DateTime64(3), merchant String,
    balance_after Decimal(18,2), reference_txn_id String,
    contract_id String, entry_type LowCardinality(String),
    posting_date DateTime64(3), sharia_metadata String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (account_id, timestamp);
```

**Materialized Views (Auto-maintained):**
```sql
-- Monthly totals used by the P3 benchmark query.
CREATE MATERIALIZED VIEW islamic_bank.mv_monthly_totals
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY month
AS SELECT toStartOfMonth(timestamp) AS month,
    count() AS txn_count,
    sum(amount) AS total_amount,
    sumIf(amount, txn_type = 'zakat') AS zakat_amount
FROM islamic_bank.transactions GROUP BY month;

-- Zakat aggregation by category for Sharia reporting.
CREATE MATERIALIZED VIEW islamic_bank.mv_monthly_zakat
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (month, zakat_category)
AS SELECT toStartOfMonth(timestamp) AS month,
    JSONExtractString(sharia_metadata, 'zakat_category') AS zakat_category,
    sum(amount) AS total_amount, count() AS txn_count
FROM islamic_bank.transactions WHERE txn_type = 'zakat'
GROUP BY month, zakat_category;
```

---

### 4.3 OpenSearch 2.19 — Full-Text Search & Fraud Detection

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

<div class="page-break"></div>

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
-- Production replication; the lab compose file uses SimpleStrategy RF=1.
CREATE KEYSPACE islamic_bank
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE islamic_bank.transactions (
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
  AND compaction = {'class': 'TimeWindowCompactionStrategy'}
  AND default_time_to_live = 63072000;
```

**Access Pattern (Single Partition Read):**
```cql
-- Last 50 transactions for mobile feed
SELECT * FROM islamic_bank.transactions
WHERE account_id = 'ACC000001' LIMIT 50;
```

### 4.5 Measured validation (10k accounts / 100k transactions)

The architecture is not only a paper design: the repository contains the loader, schemas and benchmark harness used to validate it. The table below is a compact view of the measured P99 latency (milliseconds) and bulk-load throughput; the full tables, P50/P95 values and limitations are in `LAB_REPORT.md`.

| Pattern / metric | PostgreSQL | Redis | ClickHouse | OpenSearch | ScyllaDB |
|------------------|-----------:|------:|-----------:|-----------:|---------:|
| P1 balance P99 | 0.553 | **0.265** | 125.092 | 26.749 | not measured |
| P2 last 50 P99 | **0.618** | 0.675 | 105.515 | 66.652 | not measured |
| P3 monthly totals P99 | **6.493** | 93.628 | 30.014 | 18.849 | not measured |
| P4 “zakat” P99 | **5.692** | 1,880.387 | 121.306 | 9.320 | not measured |
| Bulk transactions/s | 6,367.5 | 5,388.4 | **20,323.8** | 3,921.3 | not measured |

Three cautions belong next to this table:

- The dataset is deliberately small. PostgreSQL wins P3 and P4 locally because 100k rows fit in memory; the ClickHouse materialized view and the OpenSearch inverted index are designed for the 10M+ row regime, where their access paths stay bounded.
- ClickHouse ran in WSL2 and was queried over HTTP, so its latency includes a virtual network and JSON serialisation. It is not a like-for-like comparison with the native localhost protocols.
- ScyllaDB could not be started on the 4 GB host. The cell is empty by design; the compose stack, schema, loader and CI workflow are included so the measurement can be repeated on a larger machine.

The local winners are therefore **not** an instruction to replace the production choices blindly. They validate the access path and expose the cost of using the wrong shape; the routing in Figure 2 and the recommendations in `LAB_REPORT.md` are based on scale, durability and feature requirements as well as these numbers.

![Read routing and measured P99 values](reports/assets/pattern-routing.png)

*Figure 2 — Read routing with the measured P99 values. The solid route is the production primary; the dashed route is the fallback or the measured alternative. ScyllaDB is intentionally shown as “not measured on this host”.*

---

## 5. Change Data Capture (CDC) Pipeline

The CDC topology is the solid write path in Figure 1: PostgreSQL WAL → Debezium → Kafka → Redis / ClickHouse / OpenSearch / ScyllaDB. The important design rule is that consumers are idempotent and can replay a topic partition from offset 0; the rebuild scripts in `task4-polyglot/` assume this.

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
    "transforms.route.replacement": "islamicbank.$1",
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

These are **planning estimates** based on the 10M-row target and parallel loaders, not measurements from the 100k-row lab. The measured bulk-load rates in §4.5 provide the lower bound; a production rebuild also pays for Kafka replay, network transfer and index/compaction overhead.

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

The following figures are **indicative list-price estimates**, not quotes or measurements from this lab. They are included to show the relative cost shape of the architecture, not to be used as a budget.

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
├── LAB_REPORT.md             # Deliverable 1 (Markdown + PDF)
├── POLYGLOT_DESIGN_REPORT.md # Deliverable 2 (Markdown + PDF)
├── task1-hashchain/          # Hash chain + immudb demo
├── task2-5dbs/               # Five-store schemas, compose, data generator
├── task3-benchmark/          # Loader, benchmark harness, raw result JSON
├── task4-polyglot/           # Avro/Protobuf contracts + rebuild scripts
├── reports/
│   ├── assets/               # Architecture and pattern-routing diagrams
│   └── render_reports.py     # Markdown -> HTML -> PDF build script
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