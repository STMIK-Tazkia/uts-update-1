#!/bin/bash
# ScyllaDB Rebuild Script - Rebuilds transaction feed from Kafka (Debezium CDC)
# Usage: ./rebuild_scylla.sh [--validate-only] [--dsbulk] [--parallel N]

set -euo pipefail

SCYLLA_HOST=${SCYLLA_HOST:-localhost}
SCYLLA_PORT=${SCYLLA_PORT:-9042}
SCYLLA_KEYSPACE=${SCYLLA_KEYSPACE:-islamic_bank}
SCYLLA_USER=${SCYLLA_USER:-cassandra}
SCYLLA_PASS=${SCYLLA_PASS:-cassandra}

KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-localhost:9092}
KAFKA_TOPIC=${KAFKA_TOPIC:-islamicbank.core.transactions}

DSBULK_PARALLEL=${3:-8}
VALIDATE_ONLY=${1:-false}
USE_DSBULK=${2:-true}

LOG_FILE="/tmp/scylla_rebuild_$(date +%Y%m%d_%H%M%S).log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

validate_table() {
    log "Validating ScyllaDB table..."
    
    # Row count
    COUNT=$(cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT \
        -e "SELECT COUNT(*) FROM $SCYLLA_KEYSPACE.account_txns;" 2>/dev/null | tail -1 | xargs)
    log "ScyllaDB row count: $COUNT"
    
    # Partition count (approximate)
    PARTITIONS=$(cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT \
        -e "SELECT COUNT(*) FROM system.size_estimates WHERE keyspace_name='$SCYLLA_KEYSPACE' AND table_name='account_txns';" 2>/dev/null | tail -1 | xargs)
    log "Estimated partitions: $PARTITIONS"
    
    # Sample query latency
    log "Testing query latency for ACC000001..."
    START=$(date +%s%3N)
    cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT \
        -e "SELECT * FROM $SCYLLA_KEYSPACE.account_txns WHERE account_id = 'ACC000001' LIMIT 50;" > /dev/null 2>&1
    END=$(date +%s%3N)
    LATENCY=$((END - START))
    log "  Query latency: ${LATENCY}ms"
    
    # Compaction status
    COMPACTION=$(cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT \
        -e "SELECT * FROM system.compaction_history WHERE keyspace_name='$SCYLLA_KEYSPACE' AND table_name='account_txns' ORDER BY start_time DESC LIMIT 5;" 2>/dev/null)
    log "Recent compaction: $(echo "$COMPACTION" | wc -l) entries"
}

rebuild_with_dsbulk() {
    log "Rebuilding ScyllaDB using DSBulk from Kafka..."
    
    # 1. Truncate table
    log "Truncating table..."
    cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT \
        -e "TRUNCATE $SCYLLA_KEYSPACE.account_txns;"
    
    # 2. Load from Kafka using DSBulk
    log "Starting DSBulk load from Kafka topic: $KAFKA_TOPIC"
    log "Parallelism: $DSBULK_PARALLEL"
    
    dsbulk load \
        -url "kafka://$KAFKA_TOPIC?bootstrap.servers=$KAFKA_BOOTSTRAP" \
        -k $SCYLLA_KEYSPACE -t account_txns \
        -m "txn_id=value.txn_id, account_id=value.account_id, customer_id=value.customer_id, amount=value.amount, currency=value.currency, txn_type=value.txn_type, description=value.description, timestamp=value.timestamp, merchant=value.merchant, balance_after=value.balance_after, entry_type=value.entry_type, posting_date=value.posting_date" \
        --connector.kafka.offset.reset earliest \
        --connector.kafka.max.poll.records 500 \
        --executor.maxPerSecond 50000 \
        --executor.threads $DSBULK_PARALLEL \
        --driver.basic.load-balancing-policy local-dc \
        --driver.advanced.metadata.schema.debounce-interval 1000 \
        --log.verbosity INFO \
        2>&1 | tee -a "$LOG_FILE"
    
    DSBULK_EXIT=${PIPESTATUS[0]}
    if [ $DSBULK_EXIT -ne 0 ]; then
        log "❌ DSBulk failed with exit code $DSBULK_EXIT"
        exit 1
    fi
    
    log "DSBulk load completed"
}

rebuild_with_custom_consumer() {
    log "Rebuilding ScyllaDB using custom Kafka consumer (Python)..."
    
    cat > /tmp/scylla_loader.py << 'PYEOF'
#!/usr/bin/env python3
import json
import logging
from confluent_kafka import Consumer
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, SimpleStatement
from cassandra import ConsistencyLevel
import sys

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger()

# Kafka config
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'scylla-rebuild-' + str(__import__('time').time()),
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    'max.poll.records': 500
})
consumer.subscribe(['islamicbank.core.transactions'])

# ScyllaDB config
cluster = Cluster(['localhost'], port=9042, auth_provider=None)
session = cluster.connect('islamic_bank')

# Prepare statement
insert_stmt = session.prepare("""
    INSERT INTO account_txns (account_id, txn_time, txn_id, amount, currency, txn_type, 
                              description, merchant, balance_after, entry_type, posting_date)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""")

batch = BatchStatement(consistency_level=ConsistencyLevel.LOCAL_QUORUM)
batch_size = 0
BATCH_LIMIT = 100
total = 0

log.info("Starting consumption from Kafka...")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            # Flush remaining batch
            if batch_size > 0:
                session.execute(batch)
                log.info(f"Flushed final batch of {batch_size}")
            break
        if msg.error():
            log.error(f"Kafka error: {msg.error()}")
            continue
        
        try:
            # Debezium envelope: value is the after state
            value = json.loads(msg.value().decode('utf-8'))
            payload = value.get('payload', {})
            after = payload.get('after')
            if not after:
                continue
            
            # Parse timestamp
            from datetime import datetime
            txn_time = datetime.fromisoformat(after['timestamp'].replace('Z', '+00:00'))
            posting_date = datetime.fromisoformat(after['posting_date'].replace('Z', '+00:00')) if after.get('posting_date') else txn_time
            
            batch.add(insert_stmt, (
                after['account_id'],
                txn_time,
                after['txn_id'],
                after['amount'],
                after['currency'],
                after['txn_type'],
                after['description'],
                after.get('merchant', ''),
                after['balance_after'],
                after['entry_type'],
                posting_date
            ))
            batch_size += 1
            total += 1
            
            if batch_size >= BATCH_LIMIT:
                session.execute(batch)
                batch.clear()
                batch_size = 0
                if total % 10000 == 0:
                    log.info(f"Processed {total} records")
                    
        except Exception as e:
            log.error(f"Error processing message: {e}")
            continue

except KeyboardInterrupt:
    log.info("Interrupted, flushing...")
finally:
    if batch_size > 0:
        session.execute(batch)
    consumer.close()
    cluster.shutdown()
    log.info(f"Total records loaded: {total}")

PYEOF
    
    python3 /tmp/scylla_loader.py 2>&1 | tee -a "$LOG_FILE"
}

create_schema() {
    log "Creating ScyllaDB schema..."
    
    cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT << 'CQL'
CREATE KEYSPACE IF NOT EXISTS islamic_bank 
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

USE islamic_bank;

CREATE TABLE IF NOT EXISTS account_txns (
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
  AND default_time_to_live = 63072000
  AND gc_grace_seconds = 864000
  AND memtable_flush_period_in_ms = 1000
  AND caching = {'keys': 'ALL', 'rows_per_partition': '50'};
CQL
    
    log "Schema created/verified"
}

main() {
    log "Starting ScyllaDB rebuild"
    log "Target: $SCYLLA_HOST:$SCYLLA_PORT/$SCYLLA_KEYSPACE"
    log "Kafka: $KAFKA_BOOTSTRAP/$KAFKA_TOPIC"
    
    if [ "$VALIDATE_ONLY" = "--validate-only" ]; then
        validate_table
        exit 0
    fi
    
    # Test connections
    cqlsh -u $SCYLLA_USER -p $SCYLLA_PASS $SCYLLA_HOST $SCYLLA_PORT -e "SELECT now() FROM system.local;" > /dev/null
    log "ScyllaDB connection verified"
    
    create_schema
    
    if [ "$USE_DSBULK" = "--dsbulk" ] && command -v dsbulk &> /dev/null; then
        rebuild_with_dsbulk
    else
        log "DSBulk not available, using custom consumer"
        rebuild_with_custom_consumer
    fi
    
    validate_table
    
    log "ScyllaDB rebuild completed successfully"
    log "Log file: $LOG_FILE"
}

main "$@"