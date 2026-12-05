#!/bin/bash
# ClickHouse Rebuild Script - Rebuilds OLAP store from PostgreSQL source
# Usage: ./rebuild_clickhouse.sh [--validate-only] [--kafka-replay]

set -euo pipefail

PG_HOST=${PG_HOST:-localhost}
PG_PORT=${PG_PORT:-5432}
PG_DB=${PG_DB:-islamic_bank}
PG_USER=${PG_USER:-bench}
PG_PASS=${PG_PASS:-bench}

CH_HOST=${CH_HOST:-localhost}
CH_PORT=${CH_PORT:-9000}
CH_DB=${CH_DB:-islamic_bank}
CH_USER=${CH_USER:-default}
CH_PASS=${CH_PASS:-}

VALIDATE_ONLY=${1:-false}
KAFKA_REPLAY=${2:-false}

LOG_FILE="/tmp/clickhouse_rebuild_$(date +%Y%m%d_%H%M%S).log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

validate_counts() {
    log "Validating ClickHouse vs PostgreSQL row counts..."
    
    # PostgreSQL count
    PG_COUNT=$(PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -t -c \
        "SELECT COUNT(*) FROM core.transactions;" | xargs)
    
    # ClickHouse count
    CH_COUNT=$(clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB \
        --query="SELECT COUNT() FROM transactions" 2>/dev/null | xargs)
    
    log "PostgreSQL transactions: $PG_COUNT"
    log "ClickHouse transactions: $CH_COUNT"
    
    if [ "$PG_COUNT" -eq "$CH_COUNT" ]; then
        log "✅ Row count matches"
    else
        DIFF=$((PG_COUNT - CH_COUNT))
        PCT=$(echo "scale=2; $DIFF * 100 / $PG_COUNT" | bc -l)
        log "⚠️  Count mismatch: diff=$DIFF (${PCT}%)"
    fi
    
    # Checksum validation (sample)
    log "Running checksum validation on 1000 random rows..."
    PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -c "
        SELECT txn_id, amount, txn_type, EXTRACT(EPOCH FROM timestamp) as ts
        FROM core.transactions 
        WHERE txn_id IN (
            SELECT txn_id FROM core.transactions ORDER BY random() LIMIT 1000
        )
        ORDER BY txn_id
    " > /tmp/pg_sample.csv
    
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB \
        --query="SELECT txn_id, amount, txn_type, toUnixTimestamp(timestamp) as ts FROM transactions WHERE txn_id IN (SELECT txn_id FROM transactions ORDER BY random() LIMIT 1000) ORDER BY txn_id" \
        --format CSV > /tmp/ch_sample.csv
    
    if diff -q /tmp/pg_sample.csv /tmp/ch_sample.csv > /dev/null; then
        log "✅ Sample checksum validation passed"
    else
        log "❌ Sample checksum mismatch!"
        diff /tmp/pg_sample.csv /tmp/ch_sample.csv | head -20
    fi
}

rebuild_via_postgresql_engine() {
    log "Rebuilding ClickHouse via PostgreSQL table engine..."
    
    # Create temporary PostgreSQL engine table
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        DROP TABLE IF EXISTS pg_transactions_sync;
        CREATE TABLE pg_transactions_sync (
            txn_id String, account_id String, customer_id String,
            amount Decimal(18,2), currency FixedString(3),
            txn_type String, description String,
            timestamp DateTime64(3), merchant String,
            balance_after Decimal(18,2), reference_txn_id String,
            sharia_metadata String, contract_id String,
            entry_type String, posting_date DateTime64(3)
        ) ENGINE = PostgreSQL('$PG_HOST:$PG_PORT', '$PG_DB', 'core.transactions', '$PG_USER', '$PG_PASS');
    "
    
    # Truncate target table
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        TRUNCATE TABLE transactions;
    "
    
    # Insert from PostgreSQL engine table (parallel, chunked)
    log "Copying data from PostgreSQL to ClickHouse..."
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        INSERT INTO transactions
        SELECT * FROM pg_transactions_sync
        SETTINGS max_insert_block_size = 100000, max_threads = 8;
    "
    
    # Clean up
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        DROP TABLE pg_transactions_sync;
    "
    
    # Refresh materialized views (they auto-populate on INSERT)
    log "Waiting for materialized views to populate..."
    sleep 10
    
    # Verify MVs
    for mv in mv_monthly_pl_per_account mv_monthly_zakat mv_daily_volume mv_merchant_analysis; do
        MV_COUNT=$(clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB \
            --query="SELECT COUNT() FROM $mv" 2>/dev/null | xargs)
        log "  $mv: $MV_COUNT rows"
    done
}

rebuild_via_kafka() {
    log "Rebuilding ClickHouse via Kafka replay..."
    
    # Requires ClickHouse Kafka Engine table
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        DROP TABLE IF EXISTS kafka_transactions;
        CREATE TABLE kafka_transactions (
            txn_id String, account_id String, customer_id String,
            amount Decimal(18,2), currency FixedString(3),
            txn_type String, description String,
            timestamp DateTime64(3), merchant String,
            balance_after Decimal(18,2), reference_txn_id String,
            sharia_metadata String, contract_id String,
            entry_type String, posting_date DateTime64(3)
        ) ENGINE = Kafka()
        SETTINGS 
            kafka_broker_list = 'kafka:9092',
            kafka_topic_list = 'islamicbank.core.transactions',
            kafka_group_name = 'clickhouse_rebuild_$(date +%s)',
            kafka_format = 'JSONEachRow',
            kafka_skip_broken_messages = 100,
            kafka_num_consumers = 8;
    "
    
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        TRUNCATE TABLE transactions;
    "
    
    log "Consuming from Kafka (this may take a while)..."
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        INSERT INTO transactions SELECT * FROM kafka_transactions
        SETTINGS max_insert_block_size = 100000, max_threads = 8;
    "
    
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        DROP TABLE kafka_transactions;
    "
}

rebuild_accounts_and_contracts() {
    log "Rebuilding accounts and contracts tables..."
    
    # Accounts
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        TRUNCATE TABLE accounts;
        INSERT INTO accounts
        SELECT account_id, customer_id, account_type, currency, status, 
               opening_date, sharia_compliant, now()
        FROM postgresql('$PG_HOST:$PG_PORT', '$PG_DB', 'core.accounts', '$PG_USER', '$PG_PASS');
    "
    
    # Contracts
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query="
        TRUNCATE TABLE contracts;
        INSERT INTO contracts
        SELECT contract_id, contract_type, parties::String, terms::String, status,
               version, fatwa_reference, effective_date, expiry_date, now()
        FROM postgresql('$PG_HOST:$PG_PORT', '$PG_DB', 'core.contracts', '$PG_USER', '$PG_PASS');
    "
}

main() {
    log "Starting ClickHouse rebuild"
    log "Source: PostgreSQL $PG_HOST:$PG_PORT/$PG_DB"
    log "Target: ClickHouse $CH_HOST:$CH_PORT/$CH_DB"
    
    if [ "$VALIDATE_ONLY" = "--validate-only" ]; then
        validate_counts
        exit 0
    fi
    
    # Test connections
    PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -c "SELECT 1" > /dev/null
    clickhouse-client -h $CH_HOST --port $CH_PORT -u $CH_USER --password "$CH_PASS" -d $CH_DB --query "SELECT 1" > /dev/null
    
    log "Connections verified"
    
    if [ "$KAFKA_REPLAY" = "--kafka-replay" ]; then
        rebuild_via_kafka
    else
        rebuild_via_postgresql_engine
    fi
    
    rebuild_accounts_and_contracts
    
    validate_counts
    
    log "ClickHouse rebuild completed successfully"
    log "Log file: $LOG_FILE"
}

main "$@"