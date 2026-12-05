# Islamic Digital Bank — Polyglot Persistence Lab

This repository contains the three UTS deliverables for the polyglot-persistence
lab: the measured lab report, the architecture design document, and the code used
to generate, load, query and benchmark the five stores.

Five stores are covered: **PostgreSQL, Redis, ScyllaDB, ClickHouse and
OpenSearch**. Four access patterns are measured: point balance lookup, last 50
transactions per account, monthly aggregation, and full-text search for
descriptions containing “zakat”.

## Deliverables

| # | Deliverable | Files |
|---|-------------|-------|
| 1 | Lab report (P50/P95/P99, write throughput, four rationales, mini-lab output) | [`LAB_REPORT.md`](LAB_REPORT.md) · [`LAB_REPORT.pdf`](LAB_REPORT.pdf) |
| 2 | Polyglot design document with diagrams | [`POLYGLOT_DESIGN_REPORT.md`](POLYGLOT_DESIGN_REPORT.md) · [`POLYGLOT_DESIGN_REPORT.pdf`](POLYGLOT_DESIGN_REPORT.pdf) |
| 3 | Measurement code, schemas and five-store compose stack | `task1-hashchain/`, `task2-5dbs/`, `task3-benchmark/`, `task4-polyglot/` |

Architecture diagrams are in [`reports/assets/`](reports/assets/). The Markdown
reports are the source of the PDFs; both PDFs are rendered with Chrome headless
by [`reports/render_reports.py`](reports/render_reports.py).

## Measured result at a glance

Dataset: 10,000 accounts and 100,000 transactions (seed 42, calendar year 2024).
The values below are P99 latency in milliseconds; lower is better. Full tables,
P50/P95 values, write throughput and the threats to validity are in the lab
report.

| Pattern | PostgreSQL | Redis | ClickHouse | OpenSearch | ScyllaDB |
|---------|-----------:|------:|-----------:|-----------:|---------:|
| P1 balance lookup | 0.553 | **0.265** | 125.092 | 26.749 | not measured |
| P2 last 50 transactions | **0.618** | 0.675 | 105.515 | 66.652 | not measured |
| P3 monthly aggregation | **6.493** | 93.628 | 30.014 | 18.849 | not measured |
| P4 description contains “zakat” | **5.692** | 1,880.387 | 121.306 | 9.320 | not measured |

ScyllaDB could not be started on the 4 GB Windows host used for the run. Its
schema, loader, compose service and CI workflow are included, but no ScyllaDB
number is estimated or copied from another machine. ClickHouse ran inside WSL2
and was queried over HTTP, so its latency includes a virtual-network and JSON
round trip. These limitations are stated explicitly in the report.

## Reproduce

### 1. Generate the dataset

```bash
cd task2-5dbs
python generate_data.py --accounts 10000 --transactions 100000 --output generated_data
```

`generated_data/manifest.json` records row counts, byte counts and SHA-256
checksums. The generated CSV files are not committed; they are reproducible.

### 2. Start the five stores (Docker host with at least 16 GB RAM recommended)

```bash
cd task2-5dbs
docker compose -f docker-compose.dbs.yml up -d --wait
docker compose -f docker-compose.dbs.yml --profile tools run --rm loader \
  python ../task3-benchmark/load_data.py --db all --truncate
docker compose -f docker-compose.dbs.yml --profile tools run --rm loader \
  python ../task3-benchmark/benchmark.py --dbs all \
  --warmup 50 --runs 200 --heavy-runs 5 --include-heavy \
  --accounts 10000 --transactions 100000 --label full
```

The ScyllaDB service needs a host with enough memory for its page cache; a
4 GB host is not sufficient. On a smaller machine, run one store at a time with
`--db postgres`, `--db redis`, and so on.

### 3. Reproduce the measurements in the report

```bash
cd task3-benchmark
python load_data.py --db postgres    --truncate --output results/write_pg.json
python load_data.py --db redis       --truncate --output results/write_redis.json
python load_data.py --db opensearch  --truncate --output results/write_opensearch.json
python load_data.py --db clickhouse  --truncate --output results/write_clickhouse.json

python benchmark.py --dbs postgres redis opensearch \
  --warmup 50 --runs 200 --heavy-runs 5 --include-heavy \
  --accounts 10000 --transactions 100000 --label lab-3stores \
  --output results/benchmark_3stores.json

python benchmark.py --dbs clickhouse \
  --warmup 50 --runs 200 \
  --accounts 10000 --transactions 100000 --label clickhouse-local \
  --output results/benchmark_clickhouse.json

python merge_results.py
```

All hosts and ports are configurable with `POSTGRES_HOST`, `REDIS_HOST`,
`SCYLLA_HOST`, `CLICKHOUSE_HOST`, `CLICKHOUSE_HTTP_PORT` and `OPENSEARCH_HOST`.
The ClickHouse adapter uses the HTTP interface because the native driver hung
against the WSL2 dev build on this host.

### 4. Rebuild the PDFs

```bash
python reports/render_reports.py
```

Requires Python 3.10+, the `markdown` and `pygments` packages, and Google Chrome.
Set `CHROME_PATH` if Chrome is not in the default location.

## Mini-lab: hash chain and immudb

```bash
cd task1-hashchain
python hash_chain.py          # custom SHA-256 chain + tamper demonstration
python immudb_client.py       # verifiedSet / verifiedGet / history / safeGet
```

`immudb_client.py` expects an immudb server on `localhost:3322`; the compose file
`task1-hashchain/docker-compose.immudb.yml` starts one. Real output logs are
committed as `output_hashchain.log` and `output_immudb.log`.

## Repository layout

```text
.
├── LAB_REPORT.md / .pdf             # Deliverable 1
├── POLYGLOT_DESIGN_REPORT.md / .pdf # Deliverable 2
├── reports/                         # Diagram sources, PNGs, PDF builder
├── task1-hashchain/                 # SHA-256 chain + immudb demo
├── task2-5dbs/                      # Schemas, compose stack, dataset generator
├── task3-benchmark/                 # Loaders, benchmark harness, raw results
├── task4-polyglot/                  # Avro/Protobuf contracts and rebuild scripts
├── task5-notes/                     # Kleppmann Ch. 3/6 and DS notes
└── task6-midterm/                   # Midterm pipeline (API, Grafana, k6)
```

## Data statement

The dataset is synthetic; no real customer or transaction data is used. Every
latency and throughput value in the report comes from the JSON files in
`task3-benchmark/results/`. Where a figure is an estimate or a production
projection, the text labels it as such.
