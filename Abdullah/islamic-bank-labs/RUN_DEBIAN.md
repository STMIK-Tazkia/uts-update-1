# Running Islamic Bank Labs on Debian/Ubuntu

Complete guide to run all 6 tasks on Debian 12 (Bookworm) / Ubuntu 22.04+.

---

## 📋 Prerequisites

```bash
# Update system
sudo apt update && sudo apt upgrade -y

# Install Docker & Docker Compose
sudo apt install -y docker.io docker-compose-plugin
sudo usermod -aG docker $USER
newgrp docker  # or logout/login

# Install Python 3.11+
sudo apt install -y python3 python3-pip python3-venv

# Install k6 for load testing
sudo gpg -k
sudo gpg --no-default-keyring --keyring /usr/share/keyrings/k6-archive-keyring.gpg --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69
echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
sudo apt update && sudo apt install -y k6

# Install Git
sudo apt install -y git

# Install Make (optional but useful)
sudo apt install -y make
```

---

## 🚀 Quick Start (All Tasks)

```bash
# Clone repository
git clone https://github.com/STMIK-Tazkia/uts-update-1.git
cd uts-update-1/Abdullah/islamic-bank-labs

# Run Task 1 (Hash Chain - no Docker needed)
python3 task1-hashchain/hash_chain.py

# Run Task 1 with immudb (requires Docker)
cd task1-hashchain
docker compose -f docker-compose.immudb.yml up -d
sleep 10
python3 immudb_client.py

# Run Task 2 (5 Databases)
cd ../task2-5dbs
docker compose -f docker-compose.dbs.yml --profile all up -d
sleep 30
python3 generate_data.py --accounts 1000 --transactions 10000 --output ./test_data

# Run Task 3 (Benchmark)
cd ../task3-benchmark
pip3 install -r ../requirements.txt
python3 benchmark.py --warmup 50 --runs 200 --output results.json

# Run Task 6 (Full Pipeline)
cd ../task6-midterm
docker compose up -d postgres immudb zookeeper kafka debezium redis clickhouse opensearch scylla
sleep 60
docker compose --profile init up data-gen
docker compose up -d api grafana
```

---

## 📦 Detailed Task Instructions

### Task 1: Hash Chain + immudb

```bash
cd task1-hashchain

# 1. Hash chain demo (pure Python, no Docker)
python3 hash_chain.py

# 2. Start immudb
docker compose -f docker-compose.immudb.yml up -d

# 3. Wait for health check
echo "Waiting for immudb..."
until docker compose -f docker-compose.immudb.yml exec -T immudb immugw health 2>/dev/null | grep -q "ok"; do
    sleep 2
    echo -n "."
done
echo " Ready!"

# 4. Run immudb client demo
python3 immudb_client.py

# 5. Access immudb Web UI
# http://localhost:8080 (user: immudb, pass: immudb)

# 6. Cleanup
docker compose -f docker-compose.immudb.yml down
```

### Task 2: Five Databases + Data Generator

```bash
cd task2-5dbs

# Option A: All at once (needs ~12GB RAM)
docker compose -f docker-compose.dbs.yml --profile all up -d

# Option B: Sequential (low memory - one at a time)
docker compose -f docker-compose.dbs.yml --profile sequential up -d postgres
docker compose -f docker-compose.dbs.yml --profile sequential up -d redis
docker compose -f docker-compose.dbs.yml --profile sequential up -d scylla
docker compose -f docker-compose.dbs.yml --profile sequential up -d clickhouse
docker compose -f docker-compose.dbs.yml --profile sequential up -d opensearch

# Wait for all to be healthy
echo "Waiting for databases..."
sleep 30

# Generate test data (small for testing)
python3 generate_data.py --accounts 1000 --transactions 10000 --output ./test_data --formats csv jsonl

# Generate full dataset (10M transactions - takes 10-15 min)
# python3 generate_data.py --accounts 100000 --transactions 10000000 --output ./full_data --formats csv jsonl

# Load data into PostgreSQL
cd test_data
sudo -u postgres psql -d islamic_bank -c "\copy core.accounts FROM 'accounts.csv' CSV HEADER"
# For transactions, load in batches:
for f in transactions_part_*.csv; do
    sudo -u postgres psql -d islamic_bank -c "\copy core.transactions FROM '$f' CSV HEADER"
done

# Load into ClickHouse
clickhouse-client --query="TRUNCATE TABLE islamic_bank.transactions"
clickhouse-client --query="INSERT INTO islamic_bank.transactions FORMAT CSV" < transactions_part_001.csv
# ... repeat for all parts

# Load into Redis
cat load_redis.txt | redis-cli --pipe

# Load into ScyllaDB
cqlsh -f load_scylla.cql

# Load into OpenSearch
# Use bulk API with transactions.jsonl

# Check status
docker compose -f docker-compose.dbs.yml ps
```

### Task 3: Benchmark

```bash
cd task3-benchmark

# Install dependencies
pip3 install -r ../../requirements.txt

# Quick benchmark (50 warmup, 200 runs)
python3 benchmark.py --warmup 50 --runs 200 --output benchmark_quick.json

# Full benchmark (100 warmup, 1000 runs)
python3 benchmark.py --warmup 100 --runs 1000 --output benchmark_full.json

# Benchmark specific databases
python3 benchmark.py --dbs PostgreSQL Redis ClickHouse --runs 500

# Benchmark specific patterns
python3 benchmark.py --patterns point_lookup_balance range_scan_last50 --runs 500

# View results
cat benchmark_quick.json | jq '.results[] | "\(.db) | \(.pattern) | P50=\(.p50_ms)ms | P99=\(.p99_ms)ms | QPS=\(.qps)"'
```

### Task 4: Polyglot Design (Documentation Only)

```bash
cd task4-polyglot

# View design document
cat POLYGLOT_DESIGN.md

# View rebuild scripts (executable)
chmod +x rebuild_*.sh

# Run rebuild (requires databases running)
# ./rebuild_redis.sh
# ./rebuild_clickhouse.sh
# ./rebuild_opensearch.sh
# ./rebuild_scylla.sh
```

### Task 5: Reading Notes

```bash
cd task5-notes

cat KLEPPMANN_CH3_STORAGE.md
cat KLEPPMANN_CH6_REPLICATION.md
cat DIST_SYSTEMS_P7_REPLICATION.md
```

### Task 6: Midterm Project - Full Pipeline

```bash
cd task6-midterm

# 1. Start infrastructure (9 services)
docker compose up -d postgres immudb zookeeper kafka debezium redis clickhouse opensearch scylla

# 2. Wait for all health checks
echo "Waiting for infrastructure..."
sleep 60

# Check health
docker compose ps

# 3. Generate data (10M transactions - 10-15 min)
docker compose --profile init up data-gen

# 4. Configure CDC connectors (Debezium)
# Wait for Kafka Connect to be ready
until curl -s http://localhost:8083/ | grep -q "Kafka Connect"; do sleep 5; done

# Create PostgreSQL source connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @api/connectors/postgres-source.json

# Create sink connectors
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @api/connectors/opensearch-sink.json

curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @api/connectors/clickhouse-sink.json

curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @api/connectors/scylla-sink.json

# Verify connectors running
curl -s http://localhost:8083/connectors | jq -r '.[]' | while read c; do
    echo "=== $c ==="
    curl -s http://localhost:8083/connectors/$c/status | jq '.connector.state, .tasks[].state'
done

# 5. Start API and Grafana
docker compose up -d api grafana

# 6. Test API endpoints
echo "Testing API..."
sleep 10

curl http://localhost:8000/health | jq
curl http://localhost:8000/accounts/ACC000001/balance | jq
curl http://localhost:8000/accounts/ACC000001/transactions | jq
curl http://localhost:8000/analytics/monthly/2024/1 | jq
curl "http://localhost:8000/transactions/search?q=zakat" | jq
curl http://localhost:8000/contracts/akad:1 | jq
curl http://localhost:8000/contracts/akad:1/history | jq

# 7. Access dashboards
# Grafana: http://localhost:3000 (admin/admin)
# API Docs: http://localhost:8000/docs
# immudb UI: http://localhost:8080 (immudb/immudb)
# Kafka Connect: http://localhost:8083

# 8. Run load test
cd bench
k6 run --vus 50 --duration 5m benchmark.js

# Stress test
k6 run --vus 100 --duration 10m benchmark.js
```

---

## 🔧 Useful Commands

### Docker Management
```bash
# View logs
docker compose -f task1-hashchain/docker-compose.immudb.yml logs -f immudb
docker compose -f task2-5dbs/docker-compose.dbs.yml logs -f postgres
docker compose -f task6-midterm/docker-compose.yml logs -f api

# Restart single service
docker compose -f task6-midterm/docker-compose.yml restart clickhouse

# Clean up everything
docker compose -f task1-hashchain/docker-compose.immudb.yml down -v
docker compose -f task2-5dbs/docker-compose.dbs.yml down -v
docker compose -f task6-midterm/docker-compose.yml down -v

# Remove all unused images/volumes
docker system prune -a --volumes
```

### Database Direct Access
```bash
# PostgreSQL
docker exec -it islamic-bank-postgres psql -U bench -d islamic_bank

# ClickHouse
docker exec -it islamic-bank-clickhouse clickhouse-client

# Redis
docker exec -it islamic-bank-redis redis-cli

# ScyllaDB
docker exec -it islamic-bank-scylla cqlsh

# OpenSearch
curl -X GET "localhost:9200/_cat/indices?v"

# Kafka
docker exec -it islamic-bank-kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### Rebuild Derived Stores (Task 4)
```bash
cd task4-polyglot

# Make scripts executable
chmod +x rebuild_*.sh

# Rebuild Redis from PostgreSQL
PGPASSWORD=bench ./rebuild_redis.sh

# Rebuild ClickHouse from Kafka
./rebuild_clickhouse.sh --kafka-replay

# Rebuild OpenSearch (reset Debezium connector)
./rebuild_opensearch.sh

# Rebuild ScyllaDB from Kafka
./rebuild_scylla.sh
```

---

## 🐛 Troubleshooting

### Port Conflicts
```bash
# Check what's using ports
sudo netstat -tulpn | grep -E '(5432|6379|9042|8123|9200|3322|9092|8083|8000|3000)'

# Kill conflicting processes
sudo kill -9 $(sudo lsof -t -i:5432)
```

### Memory Issues
```bash
# Check available memory
free -h

# Increase Docker memory limit (Docker Desktop) or swap
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
```

### ScyllaDB Won't Start
```bash
# Check logs
docker logs islamic-bank-scylla

# Common fix: increase vm.max_map_count
echo 'vm.max_map_count=1048576' | sudo tee -a /etc/sysctl.conf
sudo sysctl -p
```

### OpenSearch Out of Memory
```bash
# Increase heap in docker-compose.yml
# OPENSEARCH_JAVA_OPTS=-Xms2g -Xmx2g

# Or disable security
# plugins.security.disabled=true
```

### Debezium Connector Fails
```bash
# Check connector status
curl http://localhost:8083/connectors/postgres-source/status | jq

# Common issues:
# 1. PostgreSQL publication/slot not created
# 2. Debezium user permissions
# 3. Kafka topic already exists

# Reset connector
curl -X DELETE http://localhost:8083/connectors/postgres-source
# Then recreate
```

### Python Dependencies
```bash
# If pip install fails
pip3 install --upgrade pip setuptools wheel
pip3 install -r requirements.txt

# For psycopg2 on Debian
sudo apt install -y libpq-dev gcc
pip3 install psycopg2-binary
```

---

## 📊 Expected Results

### Task 1 Output
```
[+] Adding contract versions...
   v1: 1a666dfdbf672761... (prev: 0000000000000000...)
   v2: b79ed27e60751d19... (prev: 1a666dfdbf672761...)

[OK] Verifying chain integrity... Result: VALID

[TAMPER] Silently editing v1...
[FAIL] Verifying chain after tampering... Result: INVALID
[!] Detection at index 0: Hash mismatch
```

### Task 3 Benchmark (Typical Results)
| Pattern | Best DB | P99 Latency |
|---------|---------|-------------|
| Point Lookup | Redis | ~2 ms |
| Range Scan | ScyllaDB | ~14 ms |
| Aggregation | ClickHouse MV | ~45 ms |
| Full-Text | OpenSearch | ~79 ms |

### Task 6 API Health
```json
{
  "status": "healthy",
  "stores": {
    "postgresql": "healthy",
    "redis": "healthy",
    "clickhouse": "healthy",
    "opensearch": "healthy",
    "scylladb": "healthy",
    "immudb": "healthy"
  }
}
```

---

## 📁 File Locations

```
/home/user/uts-update-1/Abdullah/islamic-bank-labs/
├── task1-hashchain/
│   ├── hash_chain.py
│   ├── immudb_client.py
│   └── docker-compose.immudb.yml
├── task2-5dbs/
│   ├── docker-compose.dbs.yml
│   ├── generate_data.py
│   ├── init-postgres.sql
│   └── init-clickhouse.sql
├── task3-benchmark/
│   └── benchmark.py
├── task4-polyglot/
│   ├── POLYGLOT_DESIGN.md
│   └── rebuild_*.sh
├── task5-notes/
│   └── *.md
├── task6-midterm/
│   ├── docker-compose.yml
│   ├── api/
│   ├── dashboard/
│   ├── bench/
│   └── data-gen/
├── LAB_REPORT.md
├── POLYGLOT_DESIGN_REPORT.md
└── RUN_DEBIAN.md (this file)
```

---

## 🎯 Complete Checklist

- [ ] Docker & Docker Compose installed
- [ ] Python 3.11+ with pip
- [ ] k6 installed
- [ ] Repository cloned
- [ ] Task 1: Hash chain demo runs
- [ ] Task 1: immudb starts and client works
- [ ] Task 2: All 5 databases healthy
- [ ] Task 2: Test data generated
- [ ] Task 3: Benchmark completes
- [ ] Task 4: Design document reviewed
- [ ] Task 5: Notes read
- [ ] Task 6: Full pipeline deployed
- [ ] Task 6: All API endpoints return data
- [ ] Task 6: Grafana dashboard loads
- [ ] Task 6: k6 load test passes thresholds

---

## 🔗 References

- **GitHub**: https://github.com/STMIK-Tazkia/uts-update-1/tree/main/Abdullah/islamic-bank-labs
- **Docker Hub**: All images from official repos
- **Debezium**: https://debezium.io/documentation/
- **ClickHouse**: https://clickhouse.com/docs/
- **ScyllaDB**: https://docs.scylladb.com/
- **OpenSearch**: https://opensearch.org/docs/
- **immudb**: https://docs.immudb.io/

---

*Last updated: December 2024*
*Tested on: Debian 12 (Bookworm), Ubuntu 22.04 LTS*