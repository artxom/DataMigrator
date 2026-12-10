-- Seed banking & edge-case heterogeneous test tables in PostgreSQL Source

CREATE TABLE IF NOT EXISTS public.acct_txn_detail (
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

CREATE INDEX IF NOT EXISTS idx_acct_txn_acct_no ON public.acct_txn_detail (acct_no);
CREATE INDEX IF NOT EXISTS idx_acct_txn_time ON public.acct_txn_detail (txn_time);

INSERT INTO public.acct_txn_detail (txn_id, acct_no, cust_name, mobile, amount, balance, is_vip, txn_time, memo)
SELECT
    gs AS txn_id,
    '622202' || LPAD(gs::text, 12, '0') AS acct_no,
    CASE WHEN gs % 3 = 0 THEN '张三丰' WHEN gs % 3 = 1 THEN '李四光' ELSE '王五' END AS cust_name,
    CASE WHEN gs % 10 = 0 THEN NULL ELSE '138' || LPAD((10000000 + gs)::text, 8, '0') END AS mobile,
    ROUND((100.12345678 + (gs * 1.25))::numeric, 8) AS amount,
    CASE WHEN gs % 15 = 0 THEN NULL ELSE ROUND((50000.00000001 + gs * 10.5)::numeric, 8) END AS balance,
    (gs % 2 = 0) AS is_vip,
    TIMESTAMP '2025-01-01 00:00:00' + ((gs % 120) || ' days')::interval + ((gs % 24) || ' hours')::interval AS txn_time,
    CASE
        WHEN gs % 7 = 0 THEN E'第一行备注,含逗号\n第二行含"双引号"与银行🏦Emoji'
        WHEN gs % 11 = 0 THEN ''
        WHEN gs % 13 = 0 THEN NULL
        ELSE '正常流水 #' || gs::text
    END AS memo
FROM generate_series(1, 500) AS gs;

-- Non-integer primary key table to verify NUMERIC -> HASH_MOD automatic fallback
CREATE TABLE IF NOT EXISTS public.string_key_ledger (
    ledger_code VARCHAR(40) PRIMARY KEY,
    branch_id VARCHAR(16) NOT NULL,
    total_amt NUMERIC(20, 4) NOT NULL,
    remark TEXT
);

INSERT INTO public.string_key_ledger (ledger_code, branch_id, total_amt, remark)
SELECT
    'LDG-' || LPAD(gs::text, 6, '0'),
    'BR' || LPAD((gs % 10)::text, 3, '0'),
    ROUND((gs * 99.95)::numeric, 4),
    '分支台账-' || gs::text
FROM generate_series(1, 200) AS gs;

ANALYZE public.acct_txn_detail;
ANALYZE public.string_key_ledger;
