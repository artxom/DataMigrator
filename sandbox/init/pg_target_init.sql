-- Target PostgreSQL instance (also hosts pre-created target table with secondary indexes for index lifecycle tests)
CREATE SCHEMA IF NOT EXISTS public;
CREATE SCHEMA IF NOT EXISTS dws_staging;

-- Pre-created target table with PK + secondary index to verify backup/drop/rebuild lifecycle
CREATE TABLE IF NOT EXISTS public.acct_txn_precreated (
    txn_id BIGINT PRIMARY KEY,
    acct_no VARCHAR(32) NOT NULL,
    cust_name VARCHAR(64) NOT NULL,
    mobile VARCHAR(20),
    amount NUMERIC(28, 8) NOT NULL,
    balance NUMERIC(28, 8),
    is_vip BOOLEAN NOT NULL DEFAULT FALSE,
    txn_time TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    memo TEXT
);

CREATE INDEX IF NOT EXISTS idx_pre_acct_no ON public.acct_txn_precreated (acct_no);
CREATE INDEX IF NOT EXISTS idx_pre_txn_time ON public.acct_txn_precreated (txn_time);
