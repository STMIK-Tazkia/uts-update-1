# Distributed Systems P7: Replication, Quorum, Raft, CFT vs BFT - Review Notes

## Replication Fundamentals

### Why Replicate?
1. **Availability**: Survive node failures
2. **Latency**: Serve reads from nearby replicas
3. **Throughput**: Scale read capacity
4. **Durability**: Multiple copies survive disasters

### Replication Lag
- **Definition**: Time between write on primary and visibility on replica
- **Causes**: Network latency, replica load, GC pauses, disk I/O
- **Impact**: Stale reads, "read your own writes" violation

### Consistency Models
| Model | Guarantee | Latency | Use Case |
|-------|-----------|---------|----------|
| **Strong (Linearizable)** | Most recent write | High | Financial balances |
| **Sequential** | Per-client order | Medium | User sessions |
| **Causal** | Cause before effect | Medium | Social feeds |
| **Eventual** | Converge eventually | Low | Analytics, caches |

---

## Quorum Systems

### Basic Quorum
```
N = Total replicas
W = Write quorum (acks required)
R = Read quorum (nodes contacted)

Strong Consistency: W + R > N
```

### Quorum Examples (N=3)

| W | R | W+R | Consistency | Write Latency | Read Latency | Availability |
|---|---|-----|-------------|---------------|--------------|--------------|
| 1 | 1 | 2 | Eventual | Low | Low | High |
| 2 | 1 | 3 | Eventual | Medium | Low | Medium |
| 1 | 2 | 3 | Eventual | Low | Medium | Medium |
| 2 | 2 | 4 | **Strong** | Medium | Medium | Medium |
| 3 | 1 | 4 | Eventual | High | Low | Low |
| 3 | 3 | 6 | **Strong** | High | High | Low |

### Flexible Quorum (Raft-style)
- **Write**: Majority (⌈N/2⌉ + 1)
- **Read**: Majority (⌈N/2⌉ + 1) or Lease Read (leader only)
- **Advantage**: Can tolerate f failures with 2f+1 nodes

### Dynamo-Style (Sloppy Quorum)
- **Hinted Handoff**: Write to healthy nodes if some down
- **Read Repair**: Fix stale replicas on read
- **Anti-Entropy**: Background Merkle tree sync
- **Trade-off**: Higher availability, eventual consistency

---

## Raft Consensus Algorithm

### Core Idea
> "Raft separates leader election, log replication, and safety"

### Node States
1. **Follower**: Passive, responds to RPCs
2. **Candidate**: Seeking votes for election
3. **Leader**: Handles all client requests, replicates log

### Term
- Logical time unit (monotonically increasing)
- Each term begins with election
- Leader serves for one term (unless re-elected)

### RPCs
1. **RequestVote**: Candidate → Followers (term, lastLogIndex, lastLogTerm)
2. **AppendEntries**: Leader → Followers (heartbeat + log entries)

### Election Process
```
1. Follower timeout → becomes Candidate, increments term
2. Votes for self, sends RequestVote to all
3. If majority votes → becomes Leader
4. If receives AppendEntries from valid Leader → becomes Follower
5. If election timeout → new election
```

### Log Replication
```
Client → Leader
Leader appends to local log
Leader sends AppendEntries to followers in parallel
Followers append, respond success
Leader commits when majority acknowledged
Leader applies to state machine, responds to client
```

### Safety Properties
1. **Election Safety**: At most one leader per term
2. **Leader Completeness**: Leader has all committed entries
3. **State Machine Safety**: Same log index → same command

### Cluster Membership Changes
- **Joint Consensus**: Old + new config overlap
- **Two-phase**: Add/remove one node at a time
- **Pre-Vote**: Prevents disrupted elections (pre-candidate phase)

---

## CFT (Crash Fault Tolerance) vs BFT (Byzantine Fault Tolerance)

### Fault Models

| Fault Type | Behavior | Examples |
|------------|----------|----------|
| **Crash-Stop** | Node stops forever | Power loss, kernel panic |
| **Crash-Recovery** | Node restarts, may lose memory | Process crash, reboot |
| **Omission** | Message lost/dropped | Network partition |
| **Byzantine** | Arbitrary (malicious/buggy) | Hacked node, software bug, hardware fault |

### CFT Algorithms (Tolerate f crash faults with 2f+1 nodes)

| Algorithm | Year | Nodes for f=1 | Leader | Used By |
|-----------|------|---------------|--------|---------|
| **Paxos** | 1998 | 3 | Multi/Stable | Chubby, Spanner |
| **Multi-Paxos** | 2001 | 3 | Stable | Most implementations |
| **Raft** | 2014 | 3 | Single | etcd, Consul, TiKV, CockroachDB |
| **Viewstamped Replication** | 1988 | 3 | Primary | Historical |

**Properties:**
- Safety: Nothing bad happens (consistency)
- Liveness: Something good eventually happens (availability when majority up)
- Message complexity: O(N) per decision

### BFT Algorithms (Tolerate f Byzantine faults with 3f+1 nodes)

| Algorithm | Year | Nodes for f=1 | Rounds | Used By |
|-----------|------|---------------|--------|---------|
| **PBFT** | 1999 | 4 | 3 | Hyperledger Fabric (optional) |
| **Tendermint** | 2018 | 4 | 2 | Cosmos, Binance Chain |
| **HotStuff** | 2019 | 4 | 3 | Facebook Libra/Diem |
| **HoneyBadgerBFT** | 2016 | 4 | Async | Research |

**PBFT Phases (3 rounds):**
1. **Pre-Prepare**: Primary → Replicas (proposal)
2. **Prepare**: Replicas ↔ Replicas (validate)
3. **Commit**: Replicas ↔ Replicas (commit)
4. **Reply**: Replicas → Client

**Trade-offs:**
- **Pros**: Tolerates arbitrary faults, no trusted leader needed
- **Cons**: 3x more nodes, 3x messages, higher latency, complex

### When to Use Which?

| Scenario | Choice | Rationale |
|----------|--------|-----------|
| Traditional DB cluster | CFT (Raft) | Trusted environment, performance critical |
| Cross-org consortium | BFT | Mutual distrust, regulatory |
| Blockchain ordering | BFT | Open participation, adversarial |
| Internal microservices | CFT | Trusted network, latency sensitive |
| Financial settlement | CFT + Audit | Cryptographic audit trail (immudb) |

---

## Application to Our Architecture

### PostgreSQL + Patroni (CFT - Raft)
- Patroni uses etcd/Consul (Raft) for leader election
- PostgreSQL streaming replication for data
- **Failover**: Automatic, < 30s
- **Consistency**: Strong (sync replica)

### ScyllaDB (CFT - Raft for metadata, Dynamo for data)
- **Schema/Topology**: Raft (system keyspace)
- **Data Replication**: Dynamo-style (configurable CL)
- **No single leader** for data writes
- **Trade-off**: Tunable consistency per query

### ClickHouse (CFT - ZooKeeper/Keeper)
- **ReplicatedMergeTree**: Uses Keeper (Raft) for coordination
- **Deduplication**: Block IDs + ZooKeeper
- **Quorum**: `insert_quorum`, `select_sequential_consistency`

### OpenSearch (CFT - Zen2/Raft)
- **Cluster State**: Raft-based (Zen2)
- **Shard Replication**: Primary + replicas
- **Write**: Primary acknowledges, async to replicas

### immudb (CFT + Cryptographic Verification)
- **Single Leader**: Append-only log
- **Verification**: Merkle tree proofs on every read
- **No consensus needed**: Single node, verification replaces replication
- **Backup**: `immuadmin` dump/restore

### Hyperledger Fabric (Optional - BFT capable)
- **Ordering Service**: 
  - **Kafka** (CFT, deprecated)
  - **Raft** (CFT, default)
  - **BFT-SMaRt** (BFT, optional)
- **Endorsement Policy**: Application-level (not consensus)

---

## Key Exam/Interview Points

### 1. Quorum Calculation
```
Q: "N=5, want strong consistency. Min W and R?"
A: W=3, R=3 (W+R=6 > 5). Or W=4, R=2. Or W=2, R=4.
```

### 2. Raft Leader Election
```
Q: "Why does Raft require majority?"
A: Ensures at most one leader per term (Election Safety).
   Two majorities must overlap in at least one node.
```

### 3. CFT vs BFT Node Count
```
Q: "How many nodes to tolerate 2 Byzantine faults?"
A: 3f+1 = 7 nodes. For CFT: 2f+1 = 5 nodes.
```

### 4. Split Brain Prevention
```
Q: "How does Raft prevent split brain?"
A: 1) Single leader per term (majority election)
   2) Log matching (leader has all committed entries)
   3) Term-based lease (leader must heartbeat)
```

### 5. Read Your Writes Consistency
```
Q: "How to ensure read-your-writes in leaderless?"
A: 1) Read from same node you wrote to (sticky session)
   2) Use R=W=N (strong quorum)
   3) Client-side caching with version vectors
```

### 6. Replication Lag Monitoring
```
Q: "What metrics indicate replication problems?"
A: 1) replication_lag_seconds growing
   2) WAL sender/sender process blocked
   3) Replica CPU/disk saturated
   4) Network errors in logs
```

---

## Summary Table

| Aspect | CFT (Raft/Paxos) | BFT (PBFT/Tendermint) |
|--------|------------------|----------------------|
| **Fault Model** | Crash/omission | Arbitrary/Byzantine |
| **Min Nodes (f=1)** | 3 | 4 |
| **Min Nodes (f=2)** | 5 | 7 |
| **Message Rounds** | 2 (steady state) | 3 |
| **Throughput** | High | Lower |
| **Latency** | Low | Higher |
| **Complexity** | Medium | High |
| **Trust Assumption** | Trusted nodes | Untrusted nodes |
| **Our Use** | All databases | Fabric ordering (optional) |