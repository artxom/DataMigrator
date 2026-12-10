# Hetero DB Migrator (Rust)

[![CI](https://github.com/example/hetero-db-migrator/actions/workflows/ci.yml/badge.svg)](https://github.com/example/hetero-db-migrator/actions/workflows/ci.yml)
[![Release](https://github.com/example/hetero-db-migrator/actions/workflows/release.yml/badge.svg)](https://github.com/example/hetero-db-migrator/actions/workflows/release.yml)

**单文件、零外部依赖、高吞吐异构数据库迁移、归档与核对工作台（Rust 全量重构版）**。  
完整吸收原 Python `dws_pg_migrator_v5` 全部能力，修复全部安全与一致性隐患，并通过可插拔 SPI Trait + 星型中间类型系统 (`CanonicalType` IR) + 四层自适应数据通道扩展为通用异构数据库底座。

---

## 核心特性

- **单文件免安装分发**：`web/` 零构建原生前端通过 `rust-embed` 编译期嵌入，SQLite 3 通过 `rusqlite(bundled)` 静态链接，100% 纯 Rust 密码学，断网内网环境双击即用。
- **四层自适应数据通道（Adaptive 4-Tier Data Plane）**：
  - **Tier 1（同实例服务端直传）**：`INSERT INTO ... SELECT`，零本机网卡/CPU 消耗。
  - **Tier 2（同协议零解析内存管道）**：PG / DWS `COPY TO STDOUT` → 有界 512KB `Bytes` 通道 → `COPY FROM STDIN`，保留极限吞吐并修复含换行 CSV 字段的行计数误差。
  - **Tier 3（异构列式有界管道 `CanonicalBatch`）**：支持 `PostgreSQL ⇄ MySQL ⇄ DWS ⇄ SQLite ⇄ Local Archive` 任意方向迁移，内置 `0x00` 空字节清洗与银行业流式脱敏算子（手机号/身份证/银行卡/姓名掩码、SHA-256 哈希）。
  - **统一本地归档（`.csv` / `.csv.gz` / `.csv.zst`）**：原子 `.part` 落盘、`manifest.json`（向下兼容 v5 `table_metadata_*.json`），支持跨库归档与还原（例如 `MySQL -> .csv.zst -> PostgreSQL`）。
- **多数据库方言支持**：
  - 运行时内置连接器：`PostgreSQL`、`Huawei Cloud DWS (GaussDB)`、`KingbaseES`、`MySQL`、`MariaDB`、`TiDB`、`OceanBase-MySQL`、`SQLite 3`、`Local Archive`。
  - 星型类型系统 (`CanonicalType` IR) 与方言 DDL/分片引擎同步覆盖 `Oracle`、`DM8`、`OceanBase-Oracle`、`SQL Server`、`ClickHouse`，便于按 Cargo Feature 增量接入驱动。
- **金融级安全与生产护栏**：
  - `XChaCha20-Poly1305` AEAD 凭据保险箱（彻底消除明文/Base64 降级），内存密码 `SecretString` 自动 `ZeroizeOnDrop`；
  - `PROD` / `UAT` / `DEV` 环境分级与内核级只读锁（`WriteGuard`），所有高危写操作与强杀操作写入 SQLite `audit_logs`；
  - 严格 `127.0.0.1` 绑定、`HttpOnly; SameSite=Strict` 会话 Cookie、恒定时间 HMAC-SHA256 `X-CSRF-Token`、严格 CSP 与零 `innerHTML` 前端。
- **工程可靠性与运维工具**：
  - 4 种智能分片（方言感知 `HASH_MOD`、`NUMERIC` 自动容错降级、`TIME` 自然月/天/小时、`CUSTOM` 单条二次哈希）；
  - 双级停止（安全暂停 vs 秒级强行中止 + `PQcancel` / MySQL `KILL QUERY` 事务回滚重置 `PENDING`）；
  - 索引 Merge-Union 防覆盖备份卸载与并行重建、`ANALYZE`、3 秒节流 WAL 延迟限流；
  - 内置**跨库表结构比对 (Schema Diff)**、**跨库金融级数据轧差核对 (COUNT + SUM)** 与**服务端活跃会话雷达**；
  - 同一二进制同时支持 **Web 工作台模式** 与 **无头 CLI 调度模式 (`run` / `recon` / `diff`)**。

---

## 快速开始

### 1. 启动本地 Web 工作台
```bash
cargo run --release --bin migrator-app
# 可选参数：
# cargo run --bin migrator-app -- --port 18080 --no-open
```

### 2. 无头 CLI 跑批模式
```bash
migrator-app run --job ./job.toml
migrator-app recon --src-conn conn_pg --src-table acct_txn_detail --tgt-conn conn_my --tgt-table pg_to_mysql_txns --sum-cols amount,balance
migrator-app diff --src-conn conn_pg --src-table acct_txn_detail --tgt-conn conn_my --tgt-table pg_to_mysql_txns
```

---

## 异构数据库 Docker 沙箱与测试体系

### 单元测试 + 属性测试 (`proptest`) + 安全与零依赖冒烟测试
```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### 启动异构数据库沙箱（PostgreSQL 16 双实例 + MySQL 8.0）并跑全量 E2E 验证
```bash
./sandbox/run_e2e_sandbox.sh
# 测试完毕清理沙箱容器与卷：
./sandbox/down.sh
```

沙箱验证覆盖：
1. `PG Source -> PG Target`（Tier 2 零解析 COPY + PK/二级索引备份卸载重建 + 8 位小数精度轧差）
2. `PG 同实例`（Tier 1 服务端 `INSERT INTO ... SELECT` + `NUMERIC -> HASH_MOD` 非整型主键自动降级）
3. `PG -> MySQL 8.0`（Tier 3 `CanonicalBatch` + 银行卡/姓名/手机号流式脱敏 + 多行/Emoji 保真 + 跨库轧差）
4. `MySQL 8.0 -> PG`（`CRC32` 分片 + `BIGINT UNSIGNED`/`JSON`/`DATETIME` 异构转换 + PG 批量 `COPY`）
5. `MySQL 8.0 -> Local Zstd (.csv.zst) -> PG` 跨库归档还原 + 双端服务端会话雷达

---

## GitHub Actions CI/CD 打包发布

- **持续集成 (`.github/workflows/ci.yml`)**：每次 `push` / `PR` 自动运行格式检查、`clippy -D warnings`、全量单元测试/冒烟测试，并拉起真实 PostgreSQL 16 + MySQL 8.0 Service 容器执行异构 E2E 验证。
- **多平台单文件打包发布 (`.github/workflows/release.yml`)**：推送语义化标签（如 `git tag v0.1.0 && git push origin v0.1.0`）自动交叉构建并发布 GitHub Release（含 `SHA256SUMS.txt`）：
  - Windows x64 (`migrator-app.exe` / `.zip`)
  - Linux x64 (`migrator-app` / `.tar.gz`)
  - macOS Apple Silicon (`aarch64-apple-darwin`) & Intel (`x86_64-apple-darwin`)
