-- Seed MySQL 8.0 heterogeneous banking tables (UNSIGNED, DECIMAL(28,8), JSON, UTF8MB4, multi-line text)
SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS bank_mysql.mysql_orders (
    order_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    customer_code VARCHAR(32) NOT NULL,
    customer_name VARCHAR(64) NOT NULL,
    phone VARCHAR(20) NULL,
    order_amount DECIMAL(28, 8) NOT NULL,
    is_settled TINYINT(1) NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL,
    extra_json JSON NULL,
    notes TEXT NULL,
    KEY idx_mysql_orders_cust (customer_code),
    KEY idx_mysql_orders_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Seed 300 deterministic rows using recursive CTE (MySQL 8 syntax: INSERT INTO ... WITH RECURSIVE ...)
INSERT INTO bank_mysql.mysql_orders (
    order_id, customer_code, customer_name, phone, order_amount, is_settled, created_at, extra_json, notes
)
WITH RECURSIVE seq(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 300
)
SELECT
    n,
    CONCAT('CUST-', LPAD(n, 6, '0')),
    CASE WHEN MOD(n, 2) = 0 THEN '赵敏' ELSE '周芷若' END,
    CASE WHEN MOD(n, 12) = 0 THEN NULL ELSE CONCAT('139', LPAD(20000000 + n, 8, '0')) END,
    CAST(250.00000001 + (n * 3.75) AS DECIMAL(28, 8)),
    MOD(n, 2),
    DATE_ADD('2025-01-01 00:00:00', INTERVAL n DAY),
    JSON_OBJECT('seq', n, 'channel', IF(MOD(n, 2) = 0, 'MOBILE', 'COUNTER')),
    CASE
        WHEN MOD(n, 9) = 0 THEN CONCAT('多行备注,逗号', CHAR(10), '第二行"引号"🏦')
        WHEN MOD(n, 13) = 0 THEN NULL
        ELSE CONCAT('MySQL订单#', n)
    END
FROM seq;

ANALYZE TABLE bank_mysql.mysql_orders;
