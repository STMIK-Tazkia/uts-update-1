#!/bin/bash
# Task 1 Runner Script
# Runs hash chain demo + immudb demo

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "========================================="
echo "TASK 1: Hash Chain + immudb"
echo "========================================="

# 1. Run Python hash chain demo
echo ""
echo ">>> Step 1: Custom SHA-256 Hash Chain Demo"
python3 hash_chain.py

# 2. Start immudb
echo ""
echo ">>> Step 2: Starting immudb..."
docker-compose -f docker-compose.immudb.yml up -d

echo ">>> Waiting for immudb to be healthy..."
sleep 5

# Check health
for i in {1..30}; do
    if docker-compose -f docker-compose.immudb.yml exec -T immudb immugw health 2>/dev/null | grep -q "ok"; then
        echo "✅ immudb is healthy"
        break
    fi
    echo "   Waiting... ($i/30)"
    sleep 2
done

# 3. Run immudb client demo
echo ""
echo ">>> Step 3: Running immudb Client Demo"
python3 immudb_client.py

echo ""
echo "========================================="
echo "TASK 1 COMPLETE"
echo "========================================="
echo ""
echo "To stop immudb:"
echo "  docker-compose -f docker-compose.immudb.yml down"
echo ""
echo "To access immudb admin UI:"
echo "  http://localhost:8080 (user: immudb, pass: immudb)"