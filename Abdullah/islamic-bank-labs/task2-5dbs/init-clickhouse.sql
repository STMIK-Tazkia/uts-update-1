-- ============================================================================
-- ClickHouse 24.x initialization - Islamic digital bank analytics
--
-- Run automatically by the container on first start:
--   /docker-entrypoint-initdb.d/init.sql
-- or manually:
--   clickhouse-client --multiquery < init-clickhouse.sql
--
-- Column order matches task2-5dbs/generate_data.py and the explicit INSERT
-- column lists in task3-benchmark/load_data.py.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS islamic_bank;

-- ----------------------------------------------------------------------------
-- Raw transaction ledger (one row per posting)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS islamic_bank.transactions
(
    txn_id           String,
    account_id       String,
    customer_id      String,
    amount           Decimal(18, 2),
    currency         FixedString(3),
    txn_type         String,
    description      String,
    timestamp        DateTime64(3, 'UTC'),
    merchant         String,
    balance_after    Decimal(18, 2),
    reference_txn_id String,
    contract_id      String,
    entry_type       LowCardinality(String),
    posting_date     DateTime64(3, 'UTC'),
    sharia_metadata  String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (account_id, timestamp)
TTL timestamp + INTERVAL 7 YEAR
SETTINGS index_granularity = 8192;

-- ----------------------------------------------------------------------------
-- Accounts (dimension table)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS islamic_bank.accounts
(
    account_id       String,
    customer_id      String,
    account_type     LowCardinality(String),
    currency         FixedString(3),
    status           LowCardinality(String),
    opening_date     Date,
    sharia_compliant UInt8,
    metadata         String
)
ENGINE = ReplacingMergeTree()
ORDER BY account_id;

-- ----------------------------------------------------------------------------
-- Pre-aggregated monthly totals used by pattern 3.
--
-- SummingMergeTree sums the numeric columns that are not part of ORDER BY.
-- The benchmark query is:
--   SELECT sum(txn_count), sum(total_amount), sum(zakat_amount)
--   FROM mv_monthly_totals WHERE month = ...
-- ----------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_monthly_totals
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY month
AS SELECT
    toStartOfMonth(timestamp) AS month,
    count()                  AS txn_count,
    sum(amount)              AS total_amount,
    sumIf(amount, txn_type = 'zakat') AS zakat_amount
FROM islamic_bank.transactions
GROUP BY month;

-- Daily volume by transaction type (operational dashboard).
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_daily_volume
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (day, txn_type)
AS SELECT
    toDate(timestamp) AS day,
    txn_type,
    count()           AS txn_count,
    sum(amount)       AS total_amount
FROM islamic_bank.transactions
GROUP BY day, txn_type;

-- Zakat by category (Sharia reporting).
CREATE MATERIALIZED VIEW IF NOT EXISTS islamic_bank.mv_monthly_zakat
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(month)
ORDER BY (month, zakat_category)
AS SELECT
    toStartOfMonth(timestamp) AS month,
    JSONExtractString(sharia_metadata, 'zakat_category') AS zakat_category,
    sum(amount) AS total_amount,
    count()     AS txn_count
FROM islamic_bank.transactions
WHERE txn_type = 'zakat'
GROUP BY month, zakat_category;

-- ----------------------------------------------------------------------------
-- Contracts (akad), mirrored from PostgreSQL for analytical joins
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS islamic_bank.contracts
(
    contract_id     String,
    contract_type   String,
    parties         String,
    terms           String,
    status          String,
    version         UInt32,
    fatwa_reference String,
    effective_date  Date,
    expiry_date     Nullable(Date),
    created_at      DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(version)
ORDER BY contract_id;

INSERT INTO islamic_bank.contracts VALUES
('akad:1', 'mudharabah',
 '{"bank": "Bank Syariah Indonesia", "entrepreneur": "PT Usaha Baru"}',
 '{"capital": 100000000, "profit_share": {"bank": 60, "entrepreneur": 40}, "term_months": 12}',
 'active', 1, 'FATWA-2024-001', '2024-01-15', NULL, now64(3)),
('akad:2', 'musharakah',
 '{"bank": "Bank Syariah Indonesia", "partner_a": "PT A", "partner_b": "PT B"}',
 '{"capital": 200000000, "shares": {"bank": 40, "partner_a": 35, "partner_b": 25}}',
 'active', 1, 'FATWA-2024-002', '2024-02-01', NULL, now64(3));

-- ----------------------------------------------------------------------------
-- Query reference (also encoded in task3-benchmark/benchmark.py)
-- ----------------------------------------------------------------------------
-- Pattern 1: latest balance
--   SELECT balance_after, timestamp FROM transactions
--   WHERE account_id = ? ORDER BY timestamp DESC LIMIT 1;
--
-- Pattern 2: last 50 transactions
--   SELECT ... FROM transactions
--   WHERE account_id = ? ORDER BY timestamp DESC LIMIT 50;
--
-- Pattern 3: monthly totals (materialized view)
--   SELECT sum(txn_count), sum(total_amount), sum(zakat_amount)
--   FROM mv_monthly_totals WHERE month = ?;
--
-- Pattern 4: substring search (column scan; use OpenSearch for real FTS)
--   SELECT count() FROM transactions WHERE description ILIKE '%zakat%';
