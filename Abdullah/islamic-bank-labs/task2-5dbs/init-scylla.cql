-- ============================================================================
-- ScyllaDB / Cassandra schema - transaction history
--
-- Apply with:
--   cqlsh scylla -f init-scylla.cql
--
-- task3-benchmark/load_data.py also creates this schema automatically, so the
-- benchmark can bootstrap a fresh container without a separate init step.
-- ============================================================================

CREATE KEYSPACE IF NOT EXISTS islamic_bank
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE islamic_bank;

CREATE TABLE IF NOT EXISTS accounts (
    account_id       text PRIMARY KEY,
    customer_id      text,
    account_type     text,
    currency         text,
    status           text,
    opening_date     date,
    sharia_compliant boolean,
    metadata         text
);

-- Partition by account: the last 50 transactions of one account are a single
-- partition slice, read in clustering order without a server-side sort.
CREATE TABLE IF NOT EXISTS transactions (
    account_id       text,
    timestamp        timestamp,
    txn_id           text,
    customer_id      text,
    amount           decimal,
    currency         text,
    txn_type         text,
    description      text,
    merchant         text,
    balance_after    decimal,
    reference_txn_id text,
    contract_id      text,
    entry_type       text,
    posting_date     timestamp,
    sharia_metadata  text,
    PRIMARY KEY ((account_id), timestamp, txn_id)
) WITH CLUSTERING ORDER BY (timestamp DESC, txn_id ASC)
  AND comment = 'Time-series ledger; one partition per account';
