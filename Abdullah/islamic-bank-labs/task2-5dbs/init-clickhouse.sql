-- ClickHouse Initialization for Islamic Banking Analytics
-- Run via: clickhouse-client -h localhost --multiquery < init-clickhouse.sql

CREATE DATABASE IF NOT EXISTS islamic_bank;

-- ============================================================
-- TRANSACTIONS TABLE (MergeTree, partitioned by month)
-- ============================================================
CREATE TABLE IF NOT EXISTS islamic_bank.transactions
(
    txn_id           String,
    account_id       String,
    customer_id      String,
    amount           Decimal(18, 2),
    currency         FixedString(3),
    txn_type         String,
    description      String,
    timestamp        DateTime64(3, 'Asia/Jakarta'),
    merchant         String,
    balance_after    Decimal(18, 2),
    sharia_metadata  String,  -- JSON string
    contract_id      String,
    entry_type       String,  -- 'debit' or 'credit'
    posting_date     DateTime64(3, 'Asia/Jakarta')
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (account_id, timestamp)
TTL timestamp + INTERVAL 7 YEAR
SETTINGS 
    index_granularity = 8192,
    merge_with_ttl_timeout = 3600;

-- ============================================================
-- MATERIALIZED VIEWS FOR COMMON AGGREGATIONS
-- ============================================================

-- Monthly P&L per account
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_monthly_pl_per_account
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (account_id, month)
AS SELECT
    account_id,
    toStartOfMonth(timestamp) AS month,
    sumIf(amount, entry_type = 'credit') AS total_credits,
    sumIf(amount, entry_type = 'debit') AS total_debits,
    count() AS txn_count,
    uniq(txn_id) AS unique_txns
FROM islamic_bank.transactions
GROUP BY account_id, month;

-- Monthly zakat aggregation
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_monthly_zakat
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (month, zakat_category)
AS SELECT
    toStartOfMonth(timestamp) AS month,
    JSONExtractString(sharia_metadata, 'zakat_category') AS zakat_category,
    SUM(amount) AS total_amount,
    COUNT() AS txn_count,
    uniq(account_id) AS unique_accounts
FROM islamic_bank.transactions
WHERE txn_type = 'zakat'
GROUP BY month, zakat_category;

-- Daily transaction volume
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_daily_volume
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (day, txn_type)
AS SELECT
    toDate(timestamp) AS day,
    txn_type,
    COUNT() AS txn_count,
    SUM(amount) AS total_amount,
    uniq(account_id) AS unique_accounts
FROM islamic_bank.transactions
GROUP BY day, txn_type;

-- Merchant analysis
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_merchant_analysis
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (month, merchant)
AS SELECT
    toStartOfMonth(timestamp) AS month,
    merchant,
    COUNT() AS txn_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount,
    uniq(account_id) AS unique_customers
FROM islamic_bank.transactions
WHERE merchant != ''
GROUP BY month, merchant;

-- ============================================================
-- CONTRACTS TABLE (for analytics on akad)
-- ============================================================
CREATE TABLE IF NOT EXISTS islamic_bank.contracts
(
    contract_id      String,
    contract_type    String,
    parties          String,  -- JSON
    terms            String,  -- JSON
    status           String,
    version          UInt32,
    fatwa_reference  String,
    effective_date   Date,
    expiry_date      Nullable(Date),
    created_at       DateTime64(3, 'Asia/Jakarta')
)
ENGINE = ReplacingMergeTree(version)
ORDER BY contract_id;

-- ============================================================
-- ACCOUNTS TABLE (denormalized for analytics)
-- ============================================================
CREATE TABLE IF NOT EXISTS islamic_bank.accounts
(
    account_id       String,
    customer_id      String,
    account_type     String,
    currency         FixedString(3),
    status           String,
    opening_date     Date,
    sharia_compliant UInt8,
    created_at       DateTime64(3, 'Asia/Jakarta')
)
ENGINE = ReplacingMergeTree()
ORDER BY account_id;

-- ============================================================
-- INDEXES FOR TEXT SEARCH (using tokenbf_v1 for bloom filter)
-- ============================================================
-- Note: For full-text, use OpenSearch. ClickHouse has limited text search.

-- ============================================================
-- SAMPLE DATA FOR TESTING
-- ============================================================
INSERT INTO islamic_bank.accounts VALUES
('ACC000001', 'CUST001', 'mudharabah', 'IDR', 'active', '2023-01-15', 1, now()),
('ACC000002', 'CUST001', 'savings', 'IDR', 'active', '2023-01-15', 1, now()),
('ACC000003', 'CUST002', 'musharakah', 'IDR', 'active', '2023-02-20', 1, now());

INSERT INTO islamic_bank.contracts VALUES
('akad:1', 'mudharabah', 
 '{"bank": "Bank Syariah Indonesia", "entrepreneur": "PT Usaha Baru"}',
 '{"capital": 100000000, "profit_share": {"bank": 60, "entrepreneur": 40}, "term_months": 12}',
 'active', 1, 'FATWA-2024-001', '2024-01-15', NULL, now()),
('akad:2', 'musharakah',
 '{"bank": "Bank Syariah Indonesia", "partner_a": "PT A", "partner_b": "PT B"}',
 '{"capital": 200000000, "shares": {"bank": 40, "partner_a": 35, "partner_b": 25}}',
 'active', 1, 'FATWA-2024-002', '2024-02-01', NULL, now());

-- ============================================================
-- USEFUL QUERIES FOR BENCHMARKING
-- ============================================================

-- Pattern 1: Point lookup - current balance (simulated via latest transaction)
-- SELECT balance_after FROM islamic_bank.transactions 
-- WHERE account_id = 'ACC000001' ORDER BY timestamp DESC LIMIT 1;

-- Pattern 2: Range scan - last 50 transactions
-- SELECT * FROM islamic_bank.transactions 
-- WHERE account_id = 'ACC000001' ORDER BY timestamp DESC LIMIT 50;

-- Pattern 3: Aggregation - monthly total
-- SELECT toStartOfMonth(timestamp) AS month, SUM(amount) AS total 
-- FROM islamic_bank.transactions 
-- WHERE timestamp >= '2024-01-01' AND timestamp < '2024-02-01'
-- GROUP BY month;

-- Pattern 4: Full-text (limited in CH, use OpenSearch)
-- SELECT COUNT() FROM islamic_bank.transactions 
-- WHERE description LIKE '%zakat%';

-- ============================================================
-- OPTIMIZATION SETTINGS
-- ============================================================
-- Set in clickhouse-server config or via SET:
-- SET max_threads = 8;
-- SET max_memory_usage = 10000000000;
-- SET use_uncompressed_cache = 1;