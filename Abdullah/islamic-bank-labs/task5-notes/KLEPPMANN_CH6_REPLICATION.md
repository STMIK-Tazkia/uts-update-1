# Kleppmann DDIA Chapter 6: Replication - Notes

## Replication Models

### 1. Single-Leader (Primary-Replica)
```
Writes → Leader → Sync/Async → Followers → Reads
```

**Characteristics:**
- All writes go to leader
- Reads can go to followers (stale reads possible)
- Simple conflict resolution (single writer)
- Leader failover required

**Synchronous vs Asynchronous:**
| Mode | Durability | Latency | Availability |
|------|------------|---------|--------------|
| Sync | High (RPO=0) | High | Low (blocks on replica down) |
| Async | Low (RPO>0) | Low | High |
| Semi-sync | Medium | Medium | Medium |

**PostgreSQL:** Streaming replication (sync/async), logical replication for CDC
**immudb:** Single-leader with Merkle tree verification

### 2. Multi-Leader (Active-Active)
```
Writes → Leader A ↔ Leader B ↔ Leader C
```

**Use Cases:**
- Multi-datacenter (geo-distributed)
- Offline-first clients
- Collaborative editing

**Challenges:**
- **Conflict Resolution**: Last-writer-wins, CRDTs, application-specific
- **Replication Lag**: Can be significant across regions
- **Auto-increment**: Need composite keys or UUIDs

**Not Recommended for:** Financial ledger (strong consistency required)

### 3. Leaderless (Dynamo-style)
```
Writes → W nodes (any) → Quorum
Reads  → R nodes (any) → Quorum
```

**Quorum Config:**
- **Strong**: `W + R > N` (e.g., W=2, R=2, N=3)
- **Eventual**: `W=1, R=1, N=3` (fast but stale)
- **Read Repair**: Async repair on read mismatch
- **Anti-Entropy**: Merkle tree comparison (background)

**Databases:**
- **ScyllaDB/Cassandra**: Tunable consistency (QUORUM, LOCAL_QUORUM, ONE)
- **OpenSearch**: Primary shard + replicas, quorum writes
- **Riak, DynamoDB**: Original implementations

---

## Consensus Algorithms

### Raft (Leader-based Consensus)
```
Leader Election → Log Replication → Safety
```

**Phases:**
1. **Leader Election**: Candidates request votes, majority wins
2. **Log Replication**: Leader appends, replicates to followers, commits on majority
3. **Safety**: Election restriction (candidate must have all committed entries)

**Properties:**
- Strong consistency (linearizable)
- Leader handles all writes
- Clear leadership (no split-brain with odd nodes)
- Used by: etcd, Consul, TiKV, CockroachDB

**Raft in Our Stack:**
- **PostgreSQL**: Not Raft (uses streaming replication)
- **etcd/Consul**: Service discovery, config (if used)
- **TiKV**: Not in our stack but Raft-based

### Paxos (Multi-Paxos)
- More complex, theoretically foundational
- Used by: Google Chubby, Spanner
- Multi-Paxos optimizes for stable leader

### CFT vs BFT

| Aspect | Crash Fault Tolerance (CFT) | Byzantine Fault Tolerance (BFT) |
|--------|----------------------------|--------------------------------|
| **Fault Model** | Nodes crash, network partitions | Nodes arbitrary (malicious, buggy) |
| **Algorithm** | Raft, Paxos | PBFT, Tendermint, HotStuff |
| **Nodes Required** | 2f+1 | 3f+1 |
| **Performance** | Higher throughput | Lower (more rounds) |
| **Use Case** | Traditional databases | Blockchain, critical infrastructure |

**Our Stack:**
- **PostgreSQL/ScyllaDB/ClickHouse/OpenSearch**: CFT (Raft/Paxos variants)
- **immudb**: CFT with cryptographic verification (Merkle proofs)
- **Hyperledger Fabric**: BFT ordering service (optional, usually CFT Kafka/Raft)

---

## Replication in Our 5 Databases

### PostgreSQL
- **Streaming Replication**: Physical (WAL), sync/async
- **Logical Replication**: Publication/subscription (for CDC)
- **Failover**: Patroni, repmgr, or manual
- **Quorum**: Synchronous_commit = `remote_apply` (strongest)

### ScyllaDB/Cassandra
- **Replication Factor (RF)**: Per keyspace (e.g., RF=3)
- **Consistency Level**: Per query (ONE, QUORUM, LOCAL_QUORUM, ALL)
- **Hinted Handoff**: Writes during replica down
- **Read Repair**: On read, repair stale replicas
- **Anti-Entropy**: `nodetool repair` (Merkle trees)

**Our Config:**
```cql
CREATE KEYSPACE islamic_bank 
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

-- Write: LOCAL_QUORUM (2 of 3 in local DC)
-- Read: LOCAL_ONE (fast) or LOCAL_QUORUM (strong)
```

### ClickHouse
- **ReplicatedMergeTree**: ZooKeeper/Keeper coordination
- **Quorum**: `insert_quorum=2`, `select_sequential_consistency=1`
- **Deduplication**: Block-level deduplication (insert IDs)
- **Failover**: Automatic via ZooKeeper

### OpenSearch
- **Primary + Replicas**: Shard-level replication
- **Write Quorum**: `wait_for_active_shards` (default 1)
- **Read**: Primary or replica (round-robin)
- **Cluster Coordination**: Zen2 (Raft-based) for cluster state

### immudb
- **Single-Leader**: With Merkle tree
- **Verification**: `verifiedGet` proves inclusion in current tree
- **Replication**: Not built-in (single node) - backup via `immuadmin`

---

## Distributed Systems P7: Replication Deep Dive

### Quorum Configurations

```
N = 3 replicas
────────────────────────────────────────────
W=1, R=1  → Fast, eventual (Dynamo default)
W=2, R=1  → Fast writes, stale reads possible
W=1, R=2  → Fast reads, writes may lose data
W=2, R=2  → Strong consistency (W+R>N), latency
W=3, R=1  → Durable writes, slow
W=1, R=3  → Durable reads, very slow
W=3, R=3  → Maximum durability, slowest
```

### Read/Write Latency Trade-offs

| Pattern | Recommended CL | Rationale |
|---------|----------------|-----------|
| Balance lookup | LOCAL_ONE (Scylla) / Primary (PG) | Low latency, acceptable stale |
| Last 50 txns | LOCAL_QUORUM | Need accurate ordering |
| Monthly report | LOCAL_ONE (analytics) | Eventual OK for reports |
| Zakat search | PRIMARY (OpenSearch) | Search accuracy critical |

### Conflict Resolution

**Last-Writer-Wins (LWW):**
- Timestamp-based (clock skew issues)
- Cassandra default with `USING TIMESTAMP`

**Application-Level:**
- Business logic resolves (e.g., highest balance wins)
- CRDTs for counters/sets

**Our Approach:**
- **PostgreSQL**: Single-leader → no conflicts
- **ScyllaDB**: LWW with client timestamps + application validation
- **ClickHouse**: Deduplication via block IDs
- **OpenSearch**: Primary shard wins

### Monitoring Replication Health

**Key Metrics:**
```promql
# PostgreSQL
pg_replication_lag_seconds > 1
pg_stat_replication.sync_state != 'sync'

# ScyllaDB
scylla_replication_factor{keyspace="islamic_bank"} < 3
scylla_hints_pending > 1000

# ClickHouse
clickhouse_replica_is_active == 0
clickhouse_replicated_fetches_latency_seconds > 5

# OpenSearch
opensearch_cluster_status{status!="green"}
opensearch_shards_unassigned > 0

# General
replication_lag_seconds > threshold
```

---

## Practical Guidelines for Our Architecture

### 1. Source of Truth (PostgreSQL + immudb)
- **PostgreSQL**: Synchronous replica for RPO=0
- **immudb**: Single node, cryptographic verification on every read
- **Failover**: Automated (Patroni) < 30s

### 2. Derived Stores (Async, Rebuildable)
- **Redis**: No replication (cache, rebuildable)
- **ClickHouse**: ReplicatedMergeTree, async OK (analytics)
- **OpenSearch**: Primary + 1 replica, async writes
- **ScyllaDB**: RF=3, LOCAL_QUORUM for writes

### 3. CDC Pipeline (Debezium → Kafka)
- **Exactly-Once**: Transactional outbox pattern
- **Ordering**: Per-account partitioning in Kafka
- **Lag Monitoring**: Critical for derived store freshness

### 4. Disaster Recovery
- **RPO**: < 1s (PostgreSQL sync replica)
- **RTO**: < 10min (auto-failover)
- **Derived Stores**: Rebuild from Kafka (45min max)

---

## Summary: Replication Decisions

| Store | Model | Consistency | Failover | Rebuild Source |
|-------|-------|-------------|----------|----------------|
| PostgreSQL | Single-Leader (Sync) | Strong | Auto (Patroni) | N/A (Source) |
| immudb | Single-Leader + Merkle | Strong (Verified) | Manual | N/A (Source) |
| Redis | None (Cache) | Eventual | N/A | PostgreSQL |
| ClickHouse | ReplicatedMergeTree | Eventual (Analytics) | Auto (ZK) | Kafka (CDC) |
| OpenSearch | Primary+Replica | Eventual (Search) | Auto (Zen2) | Kafka (CDC) |
| ScyllaDB | Leaderless (RF=3) | Tunable (QUORUM) | Auto | Kafka (CDC) |