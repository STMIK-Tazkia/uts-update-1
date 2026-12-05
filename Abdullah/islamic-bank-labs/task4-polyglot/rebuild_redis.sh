#!/bin/bash
# Redis Rebuild Script - Rebuilds cache from PostgreSQL source of truth
# Usage: ./rebuild_redis.sh [--validate-only]

set -euo pipefail

PG_HOST=${PG_HOST:-localhost}
PG_PORT=${PG_PORT:-5432}
PG_DB=${PG_DB:-islamic_bank}
PG_USER=${PG_USER:-bench}
PG_PASS=${PG_PASS:-bench}

REDIS_HOST=${REDIS_HOST:-localhost}
REDIS_PORT=${REDIS_PORT:-6379}

VALIDATE_ONLY=${1:-false}

LOG_FILE="/tmp/redis_rebuild_$(date +%Y%m%d_%H%M%S).log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

validate_counts() {
    log "Validating Redis vs PostgreSQL counts..."
    
    # Get PG account count
    PG_ACCOUNT_COUNT=$(PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -t -c \
        "SELECT COUNT(*) FROM core.accounts WHERE status = 'active';" | xargs)
    
    # Get Redis key count (balance keys)
    REDIS_BALANCE_KEYS=$(redis-cli -h $REDIS_HOST -p $REDIS_PORT KEYS "balance:*" | wc -l)
    
    log "PostgreSQL active accounts: $PG_ACCOUNT_COUNT"
    log "Redis balance keys: $REDIS_BALANCE_KEYS"
    
    if [ "$PG_ACCOUNT_COUNT" -eq "$REDIS_BALANCE_KEYS" ]; then
        log "✅ Account count matches"
    else
        log "⚠️  Count mismatch: PG=$PG_ACCOUNT_COUNT Redis=$REDIS_BALANCE_KEYS"
    fi
    
    # Sample validation: check 100 random accounts
    log "Sampling 100 accounts for balance validation..."
    MISMATCHES=0
    for i in {1..100}; do
        ACCOUNT_ID=$(PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -t -c \
            "SELECT account_id FROM core.accounts WHERE status = 'active' ORDER BY random() LIMIT 1;" | xargs)
        
        if [ -z "$ACCOUNT_ID" ]; then continue; fi
        
        PG_BALANCE=$(PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -t -c \
            "SELECT balance_after FROM core.transactions WHERE account_id = '$ACCOUNT_ID' ORDER BY timestamp DESC LIMIT 1;" | xargs)
        
        REDIS_BALANCE=$(redis-cli -h $REDIS_HOST -p $REDIS_PORT HGET "balance:$ACCOUNT_ID" current_balance)
        
        if [ "$PG_BALANCE" != "$REDIS_BALANCE" ]; then
            log "❌ Mismatch for $ACCOUNT_ID: PG=$PG_BALANCE Redis=$REDIS_BALANCE"
            ((MISMATCHES++))
        fi
    done
    
    if [ $MISMATCHES -eq 0 ]; then
        log "✅ All 100 samples match"
    else
        log "⚠️  $MISMATCHES mismatches found"
    fi
}

rebuild_balances() {
    log "Rebuilding current balances from PostgreSQL..."
    
    # Flush only balance keys (preserve sessions, rate limits)
    redis-cli -h $REDIS_HOST -p $REDIS_PORT KEYS "balance:*" | xargs -r redis-cli -h $REDIS_HOST -p $REDIS_PORT DEL
    
    # Stream from PostgreSQL to Redis
    PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -c "
        COPY (
            SELECT account_id, balance_after, timestamp
            FROM core.v_current_balances
        ) TO STDOUT WITH CSV
    " | while IFS=',' read -r account_id balance_after timestamp; do
        if [ -n "$account_id" ] && [ "$account_id" != "account_id" ]; then
            redis-cli -h $REDIS_HOST -p $REDIS_PORT HSET "balance:$account_id" \
                current_balance "$balance_after" \
                last_updated "$timestamp" > /dev/null
        fi
    done
    
    log "Balance rebuild complete"
}

rebuild_recent_txns() {
    log "Rebuilding last 50 transactions per account..."
    
    # Flush transaction keys
    redis-cli -h $REDIS_HOST -p $REDIS_PORT KEYS "txns:*" | xargs -r redis-cli -h $REDIS_HOST -p $REDIS_PORT DEL
    
    # Stream from PostgreSQL
    PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -c "
        COPY (
            SELECT account_id, txn_id, amount, txn_type, 
                   EXTRACT(EPOCH FROM timestamp)*1000 as ts_ms
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY timestamp DESC) as rn
                FROM core.transactions
            ) t WHERE rn <= 50
            ORDER BY account_id, timestamp DESC
        ) TO STDOUT WITH CSV
    " | while IFS=',' read -r account_id txn_id amount txn_type ts_ms; do
        if [ -n "$account_id" ] && [ "$account_id" != "account_id" ]; then
            # Escape JSON for Redis
            JSON_PAYLOAD=$(printf '{"txn_id":"%s","amount":%s,"type":"%s"}' "$txn_id" "$amount" "$txn_type")
            redis-cli -h $REDIS_HOST -p $REDIS_PORT ZADD "txns:$account_id" "$ts_ms" "$JSON_PAYLOAD" > /dev/null
        fi
    done
    
    # Trim to 50 per account (safety)
    redis-cli -h $REDIS_HOST -p $REDIS_PORT KEYS "txns:*" | while read key; do
        redis-cli -h $REDIS_HOST -p $REDIS_PORT ZREMRANGEBYRANK "$key" 0 -51 > /dev/null
    done
    
    log "Recent transactions rebuild complete"
}

main() {
    log "Starting Redis rebuild from PostgreSQL"
    log "Source: $PG_HOST:$PG_PORT/$PG_DB"
    log "Target: $REDIS_HOST:$REDIS_PORT"
    
    if [ "$VALIDATE_ONLY" = "--validate-only" ]; then
        validate_counts
        exit 0
    fi
    
    # Test connections
    PGPASSWORD=$PG_PASS psql -h $PG_HOST -p $PG_PORT -U $PG_USER -d $PG_DB -c "SELECT 1" > /dev/null
    redis-cli -h $REDIS_HOST -p $REDIS_PORT PING > /dev/null
    
    log "Connections verified"
    
    rebuild_balances
    rebuild_recent_txns
    
    validate_counts
    
    log "Redis rebuild completed successfully"
    log "Log file: $LOG_FILE"
}

main "$@"