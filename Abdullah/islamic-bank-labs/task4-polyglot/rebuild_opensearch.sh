#!/bin/bash
# OpenSearch Rebuild Script - Rebuilds search index from Kafka (Debezium CDC)
# Usage: ./rebuild_opensearch.sh [--validate-only] [--index-pattern PATTERN]

set -euo pipefail

OS_HOST=${OS_HOST:-localhost}
OS_PORT=${OS_PORT:-9200}
OS_USER=${OS_USER:-}
OS_PASS=${OS_PASS:-}

KAFKA_CONNECT_URL=${KAFKA_CONNECT_URL:-http://localhost:8083}
CONNECTOR_NAME=${CONNECTOR_NAME:-opensearch-sink}

INDEX_PATTERN=${2:-transactions-*}
VALIDATE_ONLY=${1:-false}

LOG_FILE="/tmp/opensearch_rebuild_$(date +%Y%m%d_%H%M%S).log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

validate_index() {
    log "Validating OpenSearch index..."
    
    # Get document count
    COUNT_RESP=$(curl -s -u "$OS_USER:$OS_PASS" "http://$OS_HOST:$OS_PORT/$INDEX_PATTERN/_count")
    DOC_COUNT=$(echo "$COUNT_RESP" | jq -r '.count // 0')
    
    log "OpenSearch document count: $DOC_COUNT"
    
    # Check index health
    HEALTH_RESP=$(curl -s -u "$OS_USER:$OS_PASS" "http://$OS_HOST:$OS_PORT/_cat/indices/$INDEX_PATTERN?h=index,status,docs.count,store.size&format=json")
    echo "$HEALTH_RESP" | jq -r '.[] | "\(.index): status=\(.status) docs=\(.docs.count) size=\(.store.size)"' | while read line; do
        log "  $line"
    done
    
    # Sample search validation
    log "Testing zakat search..."
    SEARCH_RESP=$(curl -s -u "$OS_USER:$OS_PASS" -X POST "http://$OS_HOST:$OS_PORT/$INDEX_PATTERN/_search" \
        -H 'Content-Type: application/json' -d '{
            "size": 0,
            "query": { "match": { "description": { "query": "zakat", "analyzer": "indonesian" } } }
        }')
    ZAKAT_COUNT=$(echo "$SEARCH_RESP" | jq -r '.hits.total.value // 0')
    log "  Zakat documents found: $ZAKAT_COUNT"
    
    # Test account_id term query
    log "Testing account_id lookup..."
    ACCOUNT_ID="ACC000001"
    LOOKUP_RESP=$(curl -s -u "$OS_USER:$OS_PASS" -X POST "http://$OS_HOST:$OS_PORT/$INDEX_PATTERN/_search" \
        -H 'Content-Type: application/json' -d "{
            \"size\": 1,
            \"query\": { \"term\": { \"account_id\": \"$ACCOUNT_ID\" } },
            \"sort\": [{ \"timestamp\": { \"order\": \"desc\" } }]
        }")
    HIT_COUNT=$(echo "$LOOKUP_RESP" | jq -r '.hits.total.value // 0')
    log "  Account $ACCOUNT_ID documents: $HIT_COUNT"
}

rebuild_index() {
    log "Rebuilding OpenSearch index from Kafka..."
    
    # 1. Delete existing indices
    log "Deleting existing indices: $INDEX_PATTERN"
    curl -s -u "$OS_USER:$OS_PASS" -X DELETE "http://$OS_HOST:$OS_PORT/$INDEX_PATTERN" > /dev/null
    
    # Wait for deletion
    sleep 5
    
    # 2. Get current Kafka connector status
    log "Checking Debezium connector status..."
    CONNECTOR_STATUS=$(curl -s "$KAFKA_CONNECT_URL/connectors/$CONNECTOR_NAME/status")
    CONNECTOR_STATE=$(echo "$CONNECTOR_STATUS" | jq -r '.connector.state')
    log "  Connector state: $CONNECTOR_STATE"
    
    # 3. Reset connector offsets to earliest
    log "Resetting connector offsets to earliest..."
    curl -s -X PUT "$KAFKA_CONNECT_URL/connectors/$CONNECTOR_NAME/config" \
        -H "Content-Type: application/json" \
        -d "$(curl -s "$KAFKA_CONNECT_URL/connectors/$CONNECTOR_NAME/config" | jq '.config + {"offset.reset": "earliest"}')" > /dev/null
    
    # 4. Restart connector
    log "Restarting connector..."
    curl -s -X POST "$KAFKA_CONNECT_URL/connectors/$CONNECTOR_NAME/restart" > /dev/null
    
    # 5. Monitor indexing progress
    log "Monitoring indexing progress..."
    PREV_COUNT=0
    STALL_COUNT=0
    
    while true; do
        sleep 10
        
        COUNT_RESP=$(curl -s -u "$OS_USER:$OS_PASS" "http://$OS_HOST:$OS_PORT/$INDEX_PATTERN/_count")
        CURR_COUNT=$(echo "$COUNT_RESP" | jq -r '.count // 0')
        
        log "  Indexed: $CURR_COUNT documents (+$((CURR_COUNT - PREV_COUNT)) in 10s)"
        
        if [ "$CURR_COUNT" -eq "$PREV_COUNT" ]; then
            ((STALL_COUNT++))
            if [ $STALL_COUNT -ge 6 ]; then  # 1 minute no progress
                log "  No progress for 1 minute, assuming complete"
                break
            fi
        else
            STALL_COUNT=0
        fi
        
        PREV_COUNT=$CURR_COUNT
        
        # Check connector status
        TASK_STATUS=$(curl -s "$KAFKA_CONNECT_URL/connectors/$CONNECTOR_NAME/status" | jq -r '.tasks[0].state // "UNKNOWN"')
        if [ "$TASK_STATUS" = "RUNNING" ] && [ $STALL_COUNT -ge 3 ]; then
            break
        fi
    done
    
    # 6. Refresh indices
    log "Refreshing indices..."
    curl -s -u "$OS_USER:$OS_PASS" -X POST "http://$OS_HOST:$OS_PORT/$INDEX_PATTERN/_refresh" > /dev/null
    
    # 7. Final validation
    validate_index
}

setup_ilm_policy() {
    log "Setting up Index Lifecycle Management policy..."
    
    curl -s -u "$OS_USER:$OS_PASS" -X PUT "http://$OS_HOST:$OS_PORT/_ilm/policy/transactions-ilm-policy" \
        -H 'Content-Type: application/json' -d '{
            "policy": {
                "phases": {
                    "hot": {
                        "min_age": "0ms",
                        "actions": {
                            "rollover": {
                                "max_size": "50gb",
                                "max_age": "30d"
                            },
                            "set_priority": { "priority": 100 }
                        }
                    },
                    "warm": {
                        "min_age": "30d",
                        "actions": {
                            "forcemerge": { "max_num_segments": 1 },
                            "shrink": { "number_of_shards": 1 },
                            "set_priority": { "priority": 50 }
                        }
                    },
                    "cold": {
                        "min_age": "90d",
                        "actions": {
                            "freeze": {},
                            "set_priority": { "priority": 10 }
                        }
                    },
                    "delete": {
                        "min_age": "3y",
                        "actions": { "delete": {} }
                    }
                }
            }
        }' > /dev/null
    
    # Apply template with ILM
    curl -s -u "$OS_USER:$OS_PASS" -X PUT "http://$OS_HOST:$OS_PORT/_index_template/transactions-template" \
        -H 'Content-Type: application/json' -d '{
            "index_patterns": ["transactions-*"],
            "template": {
                "settings": {
                    "number_of_shards": 3,
                    "number_of_replicas": 1,
                    "index.lifecycle.name": "transactions-ilm-policy",
                    "index.lifecycle.rollover_alias": "transactions"
                },
                "mappings": {
                    "properties": {
                        "txn_id": { "type": "keyword" },
                        "account_id": { "type": "keyword" },
                        "customer_id": { "type": "keyword" },
                        "amount": { "type": "scaled_float", "scaling_factor": 100 },
                        "currency": { "type": "keyword" },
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
                }
            }
        }' > /dev/null
    
    log "ILM policy and template configured"
}

main() {
    log "Starting OpenSearch rebuild"
    log "Target: $OS_HOST:$OS_PORT"
    log "Index pattern: $INDEX_PATTERN"
    log "Kafka Connect: $KAFKA_CONNECT_URL"
    
    if [ "$VALIDATE_ONLY" = "--validate-only" ]; then
        validate_index
        exit 0
    fi
    
    # Test connection
    curl -s -u "$OS_USER:$OS_PASS" "http://$OS_HOST:$OS_PORT/_cluster/health" > /dev/null
    log "OpenSearch connection verified"
    
    setup_ilm_policy
    rebuild_index
    
    log "OpenSearch rebuild completed successfully"
    log "Log file: $LOG_FILE"
}

main "$@"