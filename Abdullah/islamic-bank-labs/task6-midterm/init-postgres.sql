-- PostgreSQL Initialization for Islamic Banking Benchmark
-- Run automatically on first container start

-- Create extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";
CREATE EXTENSION IF NOT EXISTS "btree_gin";

-- Create schemas
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS audit;

-- ============================================================
-- CORE TABLES (Source of Truth)
-- ============================================================

-- Accounts table (100k accounts)
CREATE TABLE core.accounts (
    account_id       VARCHAR(20) PRIMARY KEY,
    customer_id      VARCHAR(20) NOT NULL,
    account_type     VARCHAR(20) NOT NULL CHECK (account_type IN ('mudharabah', 'musharakah', 'wadih', 'qard', 'savings', 'checking')),
    currency         CHAR(3) NOT NULL DEFAULT 'IDR',
    status           VARCHAR(20) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'frozen', 'closed', 'dormant')),
    opening_date     DATE NOT NULL,
    sharia_compliant BOOLEAN NOT NULL DEFAULT true,
    metadata         JSONB DEFAULT '{}',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Transactions table (10M rows target)
CREATE TABLE core.transactions (
    txn_id           VARCHAR(30) PRIMARY KEY,
    account_id       VARCHAR(20) NOT NULL REFERENCES core.accounts(account_id),
    amount           NUMERIC(18,2) NOT NULL,
    currency         CHAR(3) NOT NULL DEFAULT 'IDR',
    txn_type         VARCHAR(30) NOT NULL,
    description      TEXT,
    timestamp        TIMESTAMPTZ NOT NULL,
    merchant         VARCHAR(100),
    balance_after    NUMERIC(18,2),
    reference_txn_id VARCHAR(30),  -- for reversals/adjustments
    sharia_metadata  JSONB DEFAULT '{}',  -- fatwa_ref, zakat_category, etc.
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Ledger entries (double-entry, immutable)
CREATE TABLE core.ledger_entries (
    entry_id         BIGSERIAL PRIMARY KEY,
    txn_id           VARCHAR(30) NOT NULL REFERENCES core.transactions(txn_id),
    account_id       VARCHAR(20) NOT NULL REFERENCES core.accounts(account_id),
    entry_type       VARCHAR(10) NOT NULL CHECK (entry_type IN ('debit', 'credit')),
    amount           NUMERIC(18,2) NOT NULL,
    currency         CHAR(3) NOT NULL DEFAULT 'IDR',
    description      TEXT,
    posting_date     TIMESTAMPTZ NOT NULL,
    value_date       TIMESTAMPTZ NOT NULL,
    sharia_contract  VARCHAR(50),  -- akad reference
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Contracts (akad) - immutable, append-only
CREATE TABLE core.contracts (
    contract_id      VARCHAR(50) PRIMARY KEY,
    contract_type    VARCHAR(30) NOT NULL,
    parties          JSONB NOT NULL,
    terms            JSONB NOT NULL,
    status           VARCHAR(20) NOT NULL,
    version          INT NOT NULL DEFAULT 1,
    parent_contract_id VARCHAR(50) REFERENCES core.contracts(contract_id),
    fatwa_reference  VARCHAR(100),
    effective_date   DATE NOT NULL,
    expiry_date      DATE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================
-- INDEXES FOR ACCESS PATTERNS
-- ============================================================

-- Pattern 1: Balance per account (point lookup)
CREATE INDEX idx_transactions_account_latest 
    ON core.transactions (account_id, timestamp DESC);

-- Pattern 2: Last 50 transactions per customer (range scan)
CREATE INDEX idx_transactions_account_time 
    ON core.transactions (account_id, timestamp DESC);

-- Pattern 3: Monthly aggregation
CREATE INDEX idx_transactions_time_amount 
    ON core.transactions (timestamp, amount);

-- Pattern 4: Full-text search on description
CREATE INDEX idx_transactions_description_gin 
    ON core.transactions USING gin (to_tsvector('indonesian', description));

-- Additional indexes
CREATE INDEX idx_transactions_type ON core.transactions (txn_type);
CREATE INDEX idx_transactions_merchant ON core.transactions (merchant) WHERE merchant IS NOT NULL;
CREATE INDEX idx_ledger_account_posting ON core.ledger_entries (account_id, posting_date DESC);
CREATE INDEX idx_contracts_type_status ON core.contracts (contract_type, status);

-- ============================================================
-- PARTITIONING (for large tables)
-- ============================================================

-- Partition transactions by month
CREATE TABLE core.transactions_partitioned (LIKE core.transactions INCLUDING ALL EXCLUDING INDEXES) PARTITION BY RANGE (timestamp);

-- Create monthly partitions for 2024
DO $$
DECLARE
    start_date DATE := '2024-01-01';
    end_date DATE := '2025-01-01';
    partition_name TEXT;
    partition_start DATE;
    partition_end DATE;
BEGIN
    WHILE start_date < end_date LOOP
        partition_name := 'transactions_' || to_char(start_date, 'YYYY_MM');
        partition_start := start_date;
        partition_end := start_date + interval '1 month';
        
        EXECUTE format('CREATE TABLE core.%I PARTITION OF core.transactions_partitioned FOR VALUES FROM (%L) TO (%L)', 
                       partition_name, partition_start, partition_end);
        
        -- Indexes on each partition
        EXECUTE format('CREATE INDEX ON core.%I (account_id, timestamp DESC)', partition_name);
        EXECUTE format('CREATE INDEX ON core.%I (timestamp, amount)', partition_name);
        
        start_date := partition_end;
    END LOOP;
END $$;

-- ============================================================
-- VIEWS FOR COMMON QUERIES
-- ============================================================

-- Current balance per account
CREATE VIEW core.v_current_balances AS
SELECT DISTINCT ON (account_id) 
    account_id,
    balance_after,
    timestamp AS last_updated
FROM core.transactions
ORDER BY account_id, timestamp DESC;

-- Monthly transaction summary
CREATE VIEW core.v_monthly_summary AS
SELECT 
    date_trunc('month', timestamp)::date AS month,
    COUNT(*) AS txn_count,
    SUM(amount) FILTER (WHERE txn_type IN ('deposit', 'transfer_in', 'profit_share')) AS total_credits,
    SUM(amount) FILTER (WHERE txn_type IN ('withdrawal', 'transfer_out', 'payment', 'fee')) AS total_debits,
    SUM(amount) FILTER (WHERE txn_type = 'zakat') AS total_zakat,
    COUNT(DISTINCT account_id) AS active_accounts
FROM core.transactions
GROUP BY date_trunc('month', timestamp)
ORDER BY month;

-- ============================================================
-- SAMPLE DATA (small set for testing)
-- ============================================================

INSERT INTO core.accounts (account_id, customer_id, account_type, opening_date) VALUES
('ACC000001', 'CUST001', 'mudharabah', '2023-01-15'),
('ACC000002', 'CUST001', 'savings', '2023-01-15'),
('ACC000003', 'CUST002', 'musharakah', '2023-02-20'),
('ACC000004', 'CUST003', 'wadih', '2023-03-10'),
('ACC000005', 'CUST004', 'qard', '2023-04-05');

INSERT INTO core.contracts (contract_id, contract_type, parties, terms, status, fatwa_reference, effective_date) VALUES
('akad:1', 'mudharabah', 
 '{"bank": "Bank Syariah Indonesia", "entrepreneur": "PT Usaha Baru"}',
 '{"capital": 100000000, "profit_share": {"bank": 60, "entrepreneur": 40}, "term_months": 12}',
 'active', 'FATWA-2024-001', '2024-01-15'),
('akad:2', 'musharakah',
 '{"bank": "Bank Syariah Indonesia", "partner_a": "PT A", "partner_b": "PT B"}',
 '{"capital": 200000000, "shares": {"bank": 40, "partner_a": 35, "partner_b": 25}}',
 'active', 'FATWA-2024-002', '2024-02-01');

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA core TO bench;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA core TO bench;
GRANT USAGE ON SCHEMA core TO bench;