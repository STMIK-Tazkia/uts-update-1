-- ============================================================================
-- PostgreSQL 16 initialization - Islamic digital bank benchmark
--
-- This file is executed automatically by the postgres container on first
-- start (docker-entrypoint-initdb.d). It is also safe to run by hand:
--
--   psql -U bench -d islamic_bank -f init-postgres.sql
--
-- The schema matches task2-5dbs/generate_data.py and task3-benchmark/load_data.py
-- exactly. Column order in COPY statements is explicit, so the physical order
-- below is documentation rather than a contract.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS audit;

-- ============================================================================
-- CORE TABLES (source of truth)
-- ============================================================================

CREATE TABLE IF NOT EXISTS core.accounts (
    account_id       VARCHAR(20)  PRIMARY KEY,
    customer_id      VARCHAR(20)  NOT NULL,
    account_type     VARCHAR(20)  NOT NULL
                     CHECK (account_type IN ('mudharabah', 'musharakah', 'wadiah',
                                             'qard', 'savings', 'checking')),
    currency         CHAR(3)      NOT NULL DEFAULT 'IDR',
    status           VARCHAR(20)  NOT NULL DEFAULT 'active'
                     CHECK (status IN ('active', 'frozen', 'closed', 'dormant')),
    opening_date     DATE         NOT NULL,
    sharia_compliant BOOLEAN      NOT NULL DEFAULT TRUE,
    metadata         JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- The transaction ledger is the authoritative fact table. balance_after is
-- denormalised on purpose: the point-lookup pattern reads the latest row
-- instead of summing the whole history.
CREATE TABLE IF NOT EXISTS core.transactions (
    txn_id           VARCHAR(30)  PRIMARY KEY,
    account_id       VARCHAR(20)  NOT NULL REFERENCES core.accounts(account_id),
    customer_id      VARCHAR(20)  NOT NULL,
    amount           NUMERIC(18,2) NOT NULL,
    currency         CHAR(3)      NOT NULL DEFAULT 'IDR',
    txn_type         VARCHAR(40)  NOT NULL,
    description      TEXT,
    "timestamp"      TIMESTAMPTZ  NOT NULL,
    merchant         VARCHAR(120),
    balance_after    NUMERIC(18,2),
    reference_txn_id VARCHAR(30),
    contract_id      VARCHAR(50),
    entry_type       VARCHAR(10)  NOT NULL CHECK (entry_type IN ('debit', 'credit')),
    posting_date     TIMESTAMPTZ  NOT NULL,
    sharia_metadata  JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Double-entry ledger. Every transaction can have one or more postings; this
-- table is append-only in production and is the basis for the audit trail.
CREATE TABLE IF NOT EXISTS core.ledger_entries (
    entry_id         BIGSERIAL    PRIMARY KEY,
    txn_id           VARCHAR(30)  NOT NULL REFERENCES core.transactions(txn_id),
    account_id       VARCHAR(20)  NOT NULL REFERENCES core.accounts(account_id),
    entry_type       VARCHAR(10)  NOT NULL CHECK (entry_type IN ('debit', 'credit')),
    amount           NUMERIC(18,2) NOT NULL,
    currency         CHAR(3)      NOT NULL DEFAULT 'IDR',
    description      TEXT,
    posting_date     TIMESTAMPTZ  NOT NULL,
    value_date       TIMESTAMPTZ  NOT NULL,
    sharia_contract  VARCHAR(50),
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Akad (contract) headers. Versioned by parent_contract_id, never updated in
-- place in production; immudb stores the tamper-evident history.
CREATE TABLE IF NOT EXISTS core.contracts (
    contract_id       VARCHAR(50) PRIMARY KEY,
    contract_type     VARCHAR(30) NOT NULL,
    parties           JSONB       NOT NULL,
    terms             JSONB       NOT NULL,
    status            VARCHAR(20) NOT NULL,
    version           INT         NOT NULL DEFAULT 1,
    parent_contract_id VARCHAR(50) REFERENCES core.contracts(contract_id),
    fatwa_reference   VARCHAR(100),
    effective_date    DATE        NOT NULL,
    expiry_date       DATE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================================
-- INDEXES FOR THE FOUR ACCESS PATTERNS
-- ============================================================================

-- Pattern 1 + 2: point lookup (latest row) and last 50 rows for one account.
-- A single composite index serves both; ORDER BY timestamp DESC is index-order.
CREATE INDEX IF NOT EXISTS idx_transactions_account_ts
    ON core.transactions (account_id, "timestamp" DESC);

-- Pattern 2 variant: history by customer across all of the customer's accounts.
CREATE INDEX IF NOT EXISTS idx_transactions_customer_ts
    ON core.transactions (customer_id, "timestamp" DESC);

-- Pattern 3: monthly aggregation. A covering index lets PostgreSQL do an
-- index-only scan for count/sum over a month without touching the heap.
CREATE INDEX IF NOT EXISTS idx_transactions_ts_amount
    ON core.transactions ("timestamp") INCLUDE (amount, txn_type);

-- Pattern 4: full-text search. 'simple' is used because the default PostgreSQL
-- installation does not ship an Indonesian Hunspell dictionary. The query in
-- benchmark.py uses the identical expression so this GIN index is eligible.
CREATE INDEX IF NOT EXISTS idx_transactions_description_fts
    ON core.transactions USING gin (to_tsvector('simple', COALESCE(description, '')));

-- Secondary indexes used by the design document / operational queries.
CREATE INDEX IF NOT EXISTS idx_transactions_type
    ON core.transactions (txn_type);
CREATE INDEX IF NOT EXISTS idx_transactions_merchant
    ON core.transactions (merchant) WHERE merchant IS NOT NULL AND merchant <> '';
CREATE INDEX IF NOT EXISTS idx_ledger_account_posting
    ON core.ledger_entries (account_id, posting_date DESC);
CREATE INDEX IF NOT EXISTS idx_contracts_type_status
    ON core.contracts (contract_type, status);

-- ============================================================================
-- OPTIONAL MONTHLY PARTITIONING (same columns, used for the 10M-row target)
-- ============================================================================

CREATE TABLE IF NOT EXISTS core.transactions_partitioned
    (LIKE core.transactions INCLUDING ALL EXCLUDING INDEXES)
    PARTITION BY RANGE ("timestamp");

DO $$
DECLARE
    start_date DATE := '2024-01-01';
    end_date   DATE := '2025-01-01';
    partition_name TEXT;
    partition_start DATE;
    partition_end DATE;
BEGIN
    WHILE start_date < end_date LOOP
        partition_name  := 'transactions_' || to_char(start_date, 'YYYY_MM');
        partition_start := start_date;
        partition_end   := (start_date + INTERVAL '1 month')::date;

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS core.%I PARTITION OF core.transactions_partitioned '
            'FOR VALUES FROM (%L) TO (%L)',
            partition_name, partition_start, partition_end);

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS %I ON core.%I (account_id, "timestamp" DESC)',
            partition_name || '_account_ts', partition_name);
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS %I ON core.%I ("timestamp") INCLUDE (amount, txn_type)',
            partition_name || '_ts_amount', partition_name);

        start_date := partition_end;
    END LOOP;
END $$;

-- ============================================================================
-- ANALYTICS VIEWS / MATERIALIZED VIEWS
-- ============================================================================

CREATE OR REPLACE VIEW core.v_current_balances AS
SELECT DISTINCT ON (account_id)
       account_id,
       balance_after,
       "timestamp" AS last_updated
FROM core.transactions
ORDER BY account_id, "timestamp" DESC;

CREATE OR REPLACE VIEW core.v_monthly_summary AS
SELECT
    date_trunc('month', "timestamp")::date AS month,
    COUNT(*) AS txn_count,
    SUM(amount) FILTER (WHERE txn_type IN ('deposit', 'transfer_in', 'profit_share')) AS total_credits,
    SUM(amount) FILTER (WHERE txn_type IN ('withdrawal', 'transfer_out', 'payment', 'fee')) AS total_debits,
    SUM(amount) FILTER (WHERE txn_type = 'zakat') AS total_zakat,
    COUNT(DISTINCT account_id) AS active_accounts
FROM core.transactions
GROUP BY date_trunc('month', "timestamp")
ORDER BY month;

-- Pre-aggregated monthly totals. REFRESH MATERIALIZED VIEW CONCURRENTLY can be
-- scheduled by pg_cron in production; the benchmark measures the raw query so
-- that PostgreSQL is compared fairly with ClickHouse's raw MergeTree scan.
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.mv_monthly_totals AS
SELECT
    date_trunc('month', "timestamp")::date AS month,
    COUNT(*)                              AS txn_count,
    COALESCE(SUM(amount), 0)              AS total_amount,
    COALESCE(SUM(amount) FILTER (WHERE txn_type = 'zakat'), 0) AS zakat_amount
FROM core.transactions
GROUP BY 1;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_monthly_totals_month
    ON analytics.mv_monthly_totals (month);

-- ============================================================================
-- SEED CONTRACTS (shared with the immudb mini-lab)
-- ============================================================================

INSERT INTO core.contracts
    (contract_id, contract_type, parties, terms, status, version, fatwa_reference, effective_date)
VALUES
    ('akad:1', 'mudharabah',
     '{"bank": "Bank Syariah Indonesia", "entrepreneur": "PT Usaha Baru"}',
     '{"capital": 100000000, "profit_share": {"bank": 60, "entrepreneur": 40}, "term_months": 12}',
     'active', 1, 'FATWA-2024-001', '2024-01-15'),
    ('akad:2', 'musharakah',
     '{"bank": "Bank Syariah Indonesia", "partner_a": "PT A", "partner_b": "PT B"}',
     '{"capital": 200000000, "shares": {"bank": 40, "partner_a": 35, "partner_b": 25}}',
     'active', 1, 'FATWA-2024-002', '2024-02-01')
ON CONFLICT (contract_id) DO NOTHING;

-- ============================================================================
-- PERMISSIONS
-- ============================================================================

GRANT USAGE ON SCHEMA core, analytics, audit TO bench;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA core, analytics, audit TO bench;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA core, analytics, audit TO bench;
ALTER DEFAULT PRIVILEGES IN SCHEMA core, analytics, audit
    GRANT ALL ON TABLES TO bench;
