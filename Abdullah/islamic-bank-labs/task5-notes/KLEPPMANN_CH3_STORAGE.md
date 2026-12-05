# Kleppmann DDIA Chapter 3: Storage and Retrieval - Notes

## Key Concepts

### Data Structures for Storage Engines

| Structure | Read Path | Write Path | Use Case |
|-----------|-----------|------------|----------|
| **Hash Index** | O(1) | O(1) | Key-value, in-memory (Redis) |
| **B-Tree** | O(log n) | O(log n) | Range queries, OLTP (PostgreSQL, MySQL) |
| **LSM Tree** | O(log n) + bloom | O(1) sequential | High write throughput (ScyllaDB, Cassandra, RocksDB) |
| **Columnar** | O(columns read) | Batch | Analytics (ClickHouse, Parquet) |

### LSM Trees (Log-Structured Merge Trees)

**Write Path:**
1. Write to WAL (durability)
2. Write to MemTable (in-memory sorted structure - skip list / red-black tree)
3. When MemTable full → flush to SSTable (Sorted String Table) on disk
4. Background compaction merges SSTables

**Read Path:**
1. Check MemTable
2. Check recent SSTables (with Bloom filter)
3. Check older SSTables
4. Merge results (newest wins)

**Compaction Strategies:**
- **Size-Tiered (STCS)**: Merge same-size SSTables. Good write throughput, higher read amplification.
- **Leveled (LCS)**: SSTables organized in levels. Lower read amplification, higher write amplification.
- **Time-Window (TWCS)**: For time-series data. Partition by time window, drop entire windows.

**Trade-offs:**
- Write-optimized: Sequential writes, no random I/O on write
- Read-optimized: Need to check multiple SSTables → use Bloom filters
- Space amplification: Old versions exist until compaction

### B-Trees

**Characteristics:**
- Balanced tree, fixed page size (typically 4KB)
- Pages linked for range scans
- Copy-on-write or WAL for crash recovery

**Variants:**
- **B+Tree**: All data in leaf nodes, internal nodes only keys (PostgreSQL, MySQL InnoDB)
- **B*Tree**: Better space utilization
- **Fractal Tree**: Buffered writes for better write performance

**Advantages:**
- Mature, well-understood
- Good for range queries
- Single lookup per key (vs multiple SSTables)

**Disadvantages:**
- Random writes on update (page splits)
- Write amplification from page rewrites
- Fragmentation over time

### Columnar Storage

**Principles:**
- Store data by column, not row
- Compression per column (dictionary, RLE, delta encoding)
- Vectorized processing (SIMD)
- Read only needed columns

**Encoding:**
- **Dictionary**: Low cardinality → integer codes
- **Run-Length (RLE)**: Repeated values
- **Delta**: Monotonic sequences (timestamps)
- **Bit-packing**: Small integers
- **Frame-of-Reference**: Relative to base value

**Use Cases:**
- OLAP, analytics, aggregations
- Not suitable for point lookups or high-update workloads

---

## Application to Our 5 Databases

### PostgreSQL (B-Tree)
- **Primary**: Heap tables with B-Tree indexes
- **TOAST**: Large values compressed out-of-line
- **Partitioning**: Range partitioning on timestamp (monthly)
- **Indexes for our patterns**:
  - `(account_id, timestamp DESC)` → balance + last 50 (index-only scan possible)
  - `(timestamp, amount)` → monthly aggregation
  - `GIN(to_tsvector('indonesian', description))` → full-text

### ScyllaDB/Cassandra (LSM - Size-Tiered/Time-Window)
- **MemTable** → SSTable flush
- **Compaction**: TWCS for time-series (account_txns)
- **Clustering Key**: `timestamp DESC` for efficient last-N queries
- **Partition Key**: `account_id` → all txns for account in one partition
- **Bloom Filters**: Per SSTable for fast negative lookups

### ClickHouse (Columnar - MergeTree)
- **MergeTree**: LSM-like but columnar
- **Primary Key**: `(account_id, timestamp)` - determines sort order
- **Partition Key**: `toYYYYMM(timestamp)` - separate data parts per month
- **Granules**: 8192 rows (min read unit), marked by index
- **Compression**: Per-column (Delta for timestamps, Dictionary for enums)
- **Materialized Views**: Pre-computed aggregations (SummingMergeTree)

### Redis (In-Memory Hash/Sorted Set)
- **Hash**: `balance:{account_id}` → O(1) balance lookup
- **Sorted Set**: `txns:{account_id}` with timestamp score → O(log N + M) range
- **Persistence**: AOF (append-only file) + RDB snapshots
- **Eviction**: LRU for cache, TTL for sessions

### OpenSearch/Lucene (Inverted Index + Doc Values)
- **Inverted Index**: Term → postings list (doc IDs)
- **Doc Values**: Columnar per-field for aggregations/sorting
- **Segments**: Immutable, merged in background
- **Analyzers**: Indonesian for zakat text search
- **ILM**: Hot/Warm/Cold/Delete lifecycle

---

## Key Takeaways for Benchmarking (Task 3)

| Pattern | Best Structure | Why |
|---------|---------------|-----|
| Point lookup (balance) | Hash / B-Tree | O(1) or O(log n) single key |
| Range scan (last 50) | B-Tree / LSM (clustered) | Sequential in sort order |
| Aggregation (monthly) | Columnar / MV | Read only needed columns, pre-aggregated |
| Full-text (zakat) | Inverted Index | Term → docs mapping |

**Unreasonable Pairs (Architectural Mismatch):**
- Redis + Aggregation: No columnar, no aggregation engine
- Redis + Full-text: No inverted index
- ScyllaDB + Full-text: No inverted index (SASI deprecated)
- ClickHouse + Point lookup: Columnar, no row index, scans parts
- OpenSearch + Point lookup: Document model, not optimized for ACID point reads