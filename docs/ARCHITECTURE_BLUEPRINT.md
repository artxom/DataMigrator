# DWS ⇄ PostgreSQL 数据迁移系统深度解析与 Rust 异构数据库重构架构蓝图

> **文档受众**：Gemini Antigravity 大模型（作为后续架构设计、代码生成、模块拆解与迭代验证的权威技术规范）及系统架构师。  
> **源工程基线**：`dws_pg_migrator_v5`（Python 3 + `psycopg2` + SQLite WAL + 本地 BFF HTTP + 零构建原生 Web 工作台）。  
> **终极演进目标**：
> 1. **100% 吸收并超越**现有 v5.0 的全部核心能力（高吞吐零落盘流式迁移、本地压缩归档/还原、智能分片、精确断点续传、双级停止与服务端秒级回滚、目标表索引生命周期保护、服务端会话雷达）；
> 2. **使用 Rust 全面重构**为单文件、零运行时依赖、内存有界、无 GIL 瓶颈、自带金融级安全护栏的企业级本地工作台与 CLI 引擎；
> 3. **抽象并扩展为通用异构数据库迁移与数据开发底座**，以 Trait 插件体系平滑支持 PostgreSQL、华为云 DWS (GaussDB/openGauss)、MySQL/MariaDB/TiDB、Oracle、OceanBase、DM8（达梦）、KingbaseES（人大金仓）、SQL Server、ClickHouse 及本地文件（CSV/Gzip/Zstd/Parquet）。

---

## 0. Antigravity 阅读协议与架构不变量 (LLM Reading Contract)

当 Antigravity 在新会话或 Rust 重构项目中读取本文档时，必须遵循以下**核心不变量（Non-Negotiable Invariants）**：

1. **零外网、单文件免安装分发**：目标运行环境为银行/政企内网办公终端与内网跳板机，严禁依赖外网 CDN、在线包下载或外部中间件（Redis/Kafka/Celery）。最终产物必须为单一 Rust 可执行文件（内置压缩后的 `web/` 静态资源与 SQLite 引擎）。
2. **安全与生产合规铁律**：
   - 本地 BFF 服务**严格绑定 `127.0.0.1`**，严禁监听 `0.0.0.0`（除非显式通过受控 CLI 参数启用并配强认证）。
   - 所有数据库凭据必须经过真正的 AEAD 加密落盘，**严禁明文或纯 Base64 降级存储**，严禁出现在日志、报错信息、前端响应体与会话快照中。
   - **生产环境护栏（PROD Read-Only Guard）**：从驱动/执行内核层硬拦截对 `PROD` 或开启只读锁连接的任何写操作（`INSERT`/`COPY FROM`/`TRUNCATE`/`DROP`/`ALTER`/`CREATE`）。
   - **前端零 `innerHTML`**：所有动态 DOM 仅允许通过 `document.createElement` + `textContent` 构建；所有写接口强制校验 `HttpOnly; SameSite=Strict` Session Cookie 与 `X-CSRF-Token`。
3. **数据一致性与故障安全底线**：
   - **永不执行全表 `SELECT COUNT(*)`** 进行库表浏览或进度预估；仅使用系统目录估算值。
   - **断点续传与高危前置动作互斥**：一旦命中已存在且有成功分片的历史任务（`is_resumed_job == true`），**强制禁止**执行 `TRUNCATE` 或 `DROP_CREATE`。
   - **索引备份只做并集（Merge-Union）永不覆盖**：卸载索引前若已有备份记录，必须按名称合并后 `fsync` 落盘，避免二次失败覆盖导致原始索引定义丢失。
   - **分片事务原子性**：单个分片必须运行在独立事务（或临时文件 `.part` + 原子重命名）内；强行中止（Force Abort）必须先断流再发服务端底层取消指令（如 `PQcancel`），目标事务回滚后将该分片重置为 `PENDING` 而非 `FAILED`。
4. **双通道性能不退化**：重构为异构架构后，**同构/同协议场景（如 DWS ⇄ PG）绝不允许因通用类型解析层而劣化吞吐**——必须保留零解析字节直通管道（Fast Path）与同实例服务端直传（`INSERT INTO ... SELECT`）。

---

## 第一部分：现有系统 (Python v5.0) 深度解构与完整功能规格

### 1.1 系统分层与源码清点

当前仓库中存在**两套 UI**：现役入口 `main.py` 走的是 **Local BFF (`core/api_server.py`) + 原生 Web 工作台 (`web/`)**；`ui/` 目录为早期 Tkinter 桌面版遗留代码（未在 `main.py` 中引用，仅保留作历史参考，Rust 重构时无需移植 `ui/`，但需吸收其个别遗留小特性，如“手动指定索引备份 JSON 文件路径”）。此外，`agy_banking_toolbox_starter/` 目录定义了面向银行业工具箱的顶层演进规范。

```mermaid
flowchart TB
    subgraph Entry["启动壳层 (main.py)"]
        CLI["参数解析 (--port / --browser / --no-open)"]
        Shell["pywebview 原生窗口 (1440x900) 或 默认浏览器回退"]
    end

    subgraph Web["零构建 Web 前端 (web/)"]
        HTML["index.html (左树右表 + 3工作区Tab + 3原生Dialog)"]
        CSS["styles.css (CSS Grid / 自适应多分辨率 / content-visibility)"]
        JS["app.js (零 innerHTML / CSRF封装 / 900ms 增量轮询)"]
    end

    subgraph BFF["本地安全 BFF 层 (core/api_server.py)"]
        HTTP["ThreadingHTTPServer (仅 127.0.0.1)"]
        Sec["LocalSessionManager (HttpOnly Cookie / HMAC-SHA256 CSRF / 滑窗限流 / CSP)"]
        Ctx["MigratorBackendContext (单例 StateStore + Orchestrator + shards_version)"]
    end

    subgraph Core["核心内核层 (core/)"]
        Orch["orchestrator.py (多线程编排 / 双级停止 / 3秒WAL节流 / 遥测快照)"]
        Pipe["stream_pipe.py (BoundedMemoryPipe / CountingStreamWriter & Reader)"]
        Shard["sharding.py (HASH_MOD / NUMERIC / TIME / CUSTOM)"]
        Engine["db_engine.py (DWS/PG双引擎 / 元数据 / DDL对齐 / 索引生命周期 / Radar)"]
        Store["state_store.py (SQLite WAL / CredentialVault / SHA-256断点签名)"]
        Guard["system_guard.py (PyInstaller路径 / Windows HiDPI / 低优先级 / GC裁剪)"]
    end

    Entry --> HTTP
    Web <-->|"HTTP JSON (127.0.0.1)"| HTTP
    HTTP --> Sec --> Ctx
    Ctx --> Orch
    Ctx --> Engine
    Ctx --> Store
    Orch --> Pipe
    Orch --> Shard
    Orch --> Engine
    Orch --> Store
    Orch --> Guard
```

| 模块路径 | 行数 | 核心职责 | 关键对外类 / 函数 |
| :--- | ---: | :--- | :--- |
| `main.py` | 90 | 程序入口，启用 HiDPI、拉起本地 BFF 并打开 `pywebview` 或浏览器 | `main()` |
| `core/system_guard.py` | 85 | 运行目录与 `_MEIPASS` 静态资源解析、Windows HiDPI/后台优先级、物理内存回收 | `APP_DIR`, `WEB_STATIC_DIR`, `set_process_background_friendly_priority`, `trim_process_memory_and_gc` |
| `core/state_store.py` | 677 | SQLite3 WAL 状态持久化、多连接管理、凭据加密、UI 会话快照、断点续传 | `_CredentialVault`, `StateStore` |
| `core/stream_pipe.py` | 270 | 零落盘有界内存管道（512KB 块聚合 + 秒级唤醒熔断）、流字节/行计数封装 | `ForceAbortedError`, `BoundedMemoryPipe`, `CountingStreamWriter`, `CountingStreamReader` |
| `core/sharding.py` | 143 | 4 种无重叠分片 `WHERE` 子句生成器 | `ShardingEngine` |
| `core/db_engine.py` | 1028 | DWS/PG 底层连接、硬件探测、智能调优、元数据浏览、列映射、DDL、索引备份恢复、WAL 延迟、服务端雷达 | `DatabaseEngine`, `SYSTEM_HIDDEN_COLUMNS` |
| `core/orchestrator.py` | 1283 | 3 种作业并发编排、同实例直传分流、双级停止、`PQcancel`、遥测聚合、环形日志缓冲 | `MigrationOrchestrator` |
| `core/api_server.py` | 729 | `127.0.0.1` HTTP 服务、安全头/CSP/CSRF/限流、静态资源边界检查、17 个 REST 接口 | `LocalSessionManager`, `MigratorBackendContext`, `MigratorRequestHandler` |
| `web/index.html`, `styles.css`, `app.js` | 3430 | 经典“左树右表”工作台界面、多连接与库表树、字段映射表、分片与调优表单、实时监控台、服务端会话雷达 | 零外部依赖原生 SPA |

---

### 1.2 数据持久化模型与状态机 (`core/state_store.py`)

#### 1.2.1 SQLite 表结构（`migration_state.db`，开启 `PRAGMA journal_mode=WAL;`）

1. **`saved_connections`**（现役多连接配置）：
   - 字段：`id (PK)`, `name`, `db_type ('DWS'|'PG')`, `host`, `port`, `dbname`, `user`, `password_enc`, `schema_name`, `updated_at`。
   - 排序约定：`default_source` 排第 0，`default_target` 排第 1，其余按 `name ASC`。
   - 更新密码策略：传入 `clear_password=true` 则清空；传入非空 `password` 则加密覆盖；为空字符串则保留原密文。
2. **`connection_profiles`**（v4 历史遗留表，按 `role='SOURCE'|'TARGET'` 主键，首次启动自动迁移至 `saved_connections`）。
3. **`app_kv_settings`**（键值配置表）：
   - `setting_key = 'LAST_UI_SESSION'` 存储去除密码后的完整 UI 表单 JSON，同时双写至 `APP_DIR/last_session_config.json`。
4. **`migration_jobs`**（作业主表）：
   - 字段：`job_id (PK)`, `job_type ('DB_SYNC'|'LOCAL_BACKUP'|'LOCAL_RESTORE')`, `source_schema`, `source_table`, `target_schema`, `target_table`, `local_dir`, `shard_mode`, `total_shards`, `created_at`, `updated_at`。
5. **`migration_shards`**（分片断点明细表）：
   - 联合主键 `(job_id, shard_id)`；`shard_id` 从 `1` 递增到 `N`。
   - 字段：`where_clause`（本地还原模式下存放分片文件名）, `status`, `rows_transferred`, `bytes_transferred`, `duration_sec`, `error_msg`, `file_path`, `updated_at`。

#### 1.2.2 精确断点签名算法 (`compute_job_signature`)

```text
SHA256_input = concat(
    for wc in where_clauses: utf8(wc.strip()) + 0x00,
    for (sc, tc) in column_pairs: utf8("{sc}->{tc}") + 0x01
)
digest_short = hex(SHA256(SHA256_input))[0..12]
job_id = "{job_type}::{source_schema}.{source_table}->{target_schema}.{target_table}::{local_dir}::{shard_mode}::{len(where_clauses)}::{digest_short}"
```

#### 1.2.3 分片生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> PENDING : find_or_create_job 创建新作业
    PENDING --> RUNNING : Worker 线程领取分片
    RUNNING --> SUCCESS : 数据流完成且目标事务 COMMIT / 文件原子 rename
    RUNNING --> FAILED : SQL异常 / 网络断连 / IO错误 (目标事务 ROLLBACK)
    RUNNING --> PENDING : 用户触发 Force Abort (PQcancel + 目标事务 ROLLBACK + 删 .part)
    RUNNING --> FAILED : 进程异常崩溃后下次续传自动扫描重置 ("Interrupted in previous run")
    FAILED --> RUNNING : 用户点击断点续传 / 重试失败分片
    SUCCESS --> [*] : 断点续传时自动跳过
```

---

### 1.3 核心引擎机制详述

#### 1.3.1 三大作业模式与全链路执行时序

```mermaid
sequenceDiagram
    participant UI as Web 工作台
    participant BFF as api_server
    participant Orch as MigrationOrchestrator
    participant Store as StateStore (SQLite)
    participant Src as 源端数据库 / 本地目录
    participant Pipe as BoundedMemoryPipe (内存中)
    participant Tgt as 目标端数据库 / 本地目录

    UI->>BFF: POST /api/jobs/start
    BFF->>Orch: 后台线程启动 run_db_to_db_sync / backup / restore
    Orch->>Src: get_table_estimated_rows (pg_class.reltuples)
    Orch->>Src: build_shard_where_list (探测分布键或 MIN/MAX)
    Orch->>Store: find_or_create_job (计算 SHA-256 签名, 判定 is_resumed)
    Note over Orch,Tgt: has_completed_shards = is_resumed && (succ_cnt > 0)
    Orch->>Tgt: ensure_target_table_and_align_columns (若非续传才执行 TRUNCATE/DROP_CREATE; 不存在则自动建表)
    opt drop_and_rebuild_indexes == true
        Orch->>Tgt: backup_and_drop_target_indexes (先 Merge-Union 落盘 JSON + fsync, 再卸载二级索引与 PK/UNIQUE)
    end
    opt disable_autovacuum / try_unlogged
        Orch->>Tgt: ALTER TABLE SET autovacuum=false / SET UNLOGGED (主从库报错自动回退)
    end
    par ThreadPoolExecutor (max_workers = 1..32)
        loop 每个待执行分片 (status != SUCCESS)
            Orch->>Store: update_shard_status(RUNNING)
            alt 同实例且 prefer_server_side_sql == true
                Orch->>Tgt: SET synchronous_commit=off; INSERT INTO tgt SELECT ... FROM src WHERE shard
            else 跨库流式同步
                Orch->>Src: [子线程] COPY (SELECT ... WHERE shard) TO STDOUT WITH (FORMAT csv)
                Src->>Pipe: write() 512KB 聚合入有界队列 (2~8MB/worker)
                Pipe->>Tgt: [主工作线程] COPY tgt (cols) FROM STDIN WITH (FORMAT csv)
            else 本地备份
                Orch->>Src: COPY ... TO STDOUT -> CountingStreamWriter -> .part (Gzip 1/6 或裸 CSV)
                Orch->>Tgt: os.replace(.part -> final_path)
            else 本地还原
                Src->>Tgt: CountingStreamReader (.csv.gz/.csv) -> COPY FROM STDIN
            end
            Orch->>Tgt: COMMIT
            Orch->>Store: update_shard_status(SUCCESS, rows, bytes, dur)
            Orch->>Tgt: _wait_for_wal_lag_if_needed (3s TTL 缓存探测, 超阈值休眠 5s)
        end
    end
    opt 全部 pending_count == 0
        Orch->>Tgt: 恢复 LOGGED 模式 -> 并行重建约束与索引 (maintenance_work_mem=2GB, workers=4) -> 恢复 autovacuum -> ANALYZE
    end
```

#### 1.3.2 零落盘有界内存管道 (`core/stream_pipe.py`)

- **单管道内存预算**：`per_worker_pipe_bytes = clamp(48MB // max_workers, min=2MB, max=8MB)`，整机传输缓冲严格封顶在 `~48MB` 以内。
- **512KB 块聚合（Coalescing）**：`BoundedMemoryPipe` 与 `CountingStreamWriter` 均维护内部 `_write_staging` `bytearray`，攒满 `min(512KB, copy_chunk_bytes)` 后一次性转成不可变 `bytes` 推入 `deque`，大幅降低锁竞争、系统调用与 Python 对象分配频率。
- **零拷贝读切片**：读端通过 `memoryview` 维护 `_read_remainder` 切片，避免大块反复拼接。
- **双端背压与阻塞唤醒**：使用 `threading.Condition`，写满阻塞等待 `0.2s` 轮询检查 `_aborted` / `_closed_read`；读空阻塞等待 `_closed_write` / `writer_exception` / `_aborted`。
- **毫秒级强行中止**：`abort_immediately()` 在持锁下置位 `_aborted=True`、清空队列并 `notify_all()`，所有读写线程立即抛出 `ForceAbortedError`。

#### 1.3.3 双级停止机制 (`core/orchestrator.py`)

| 停止级别 | API 参数 | 行为细节 | 目标库数据与断点状态 |
| :--- | :--- | :--- | :--- |
| **安全暂停 (Safe Stop)** | `mode: "SAFE"` | 仅置位 `stop_event`；线程池中未开始的分片直接返回 `"STOPPED"`，**正在传输的分片继续跑完并提交** | 飞行中分片变为 `SUCCESS`，其余保持 `PENDING`，零数据浪费 |
| **秒级强行中止 (Force Abort)** | `mode: "FORCE"` | 1. 置位 `stop_event` 与 `force_abort_event`<br>2. 遍历 `_active_pipes` 调用 `abort_immediately()` 瞬断内存流<br>3. 启动后台线程遍历 `_active_conns` 调用 `conn.cancel()`（libpq `PQcancel` 带外取消包）<br>4. 工作线程捕获 `ForceAbortedError` / cancel 异常，执行 `conn.rollback()` 并清理 `.part` 临时文件 | 未提交分片事务**完全回滚**，SQLite 中对应分片状态**重置为 `PENDING`**（不是 `FAILED`），便于干净续传 |

#### 1.3.4 智能分片引擎 (`core/sharding.py` & `orchestrator.build_shard_where_list`)

1. **`HASH_MOD`（分布键/离散列哈希取模，默认推荐）**：
   - 未指定列名时自动调用 `inspect_table_columns_and_keys()`：优先级 `DWS 分布键 (pg_catalog.getdistributekey)` > `主键首列 (pg_index.indisprimary)` > `表首列`。
   - 生成表达式：`[({base_filter}) AND ]MOD(ABS(hashtext("{col}"::text)::bigint), {N}) = {0..N-1}` + 可选 `"{col}" IS NULL` 兜底分片。
   - **设计巧思**：先 `::text` 再 `hashtext()` 再 `::bigint` 后 `ABS()`，避免 `INT32_MIN (-2147483648)` 取绝对值溢出，且对字符串、UUID、数值、组合码均通用。
2. **`NUMERIC`（数值/自增主键均匀区间）**：
   - 执行 `SELECT MIN("col")::bigint, MAX("col")::bigint FROM "sch"."tbl"`。
   - 步长 `step = max(1, ceil((max - min + 1) / num_shards))`，左闭右开 `>= curr AND < nxt`，附加可选 `IS NULL`。
   - **自动容错降级**：若 `MIN/MAX::bigint` 报错（例如列是字符串或 UUID），自动捕获并平滑切换为 `HASH_MOD` 切分 `num_shards` 批！
3. **`TIME`（时间范围自动分片）**：
   - 支持 5 种输入格式（`YYYY-MM-DD[ HH:MM[:SS]]` 与 `/` 分隔），按自然月（每月 1 日 00:00:00 边界）、按天、按小时生成左闭右开区间 `>= '...' AND < '...'`。
4. **`CUSTOM`（自定义 WHERE 列表）**：
   - 按行拆分，自动去除行尾 `;` 和行首 `WHERE `；空输入回退 `["1=1"]`。
   - **单条件二次哈希拆分**：若用户仅填 1 条条件（如 `1=1` 或 `etl_dt='2026-10-01'`）且设置 `custom_auto_shards > 1`，自动以该条件为 `base_filter` 叠加分布键 `HASH_MOD` 二次切分！

#### 1.3.5 数据库内核能力与 DWS / PG 双引擎适配 (`core/db_engine.py`)

1. **隐藏系统列黑名单 (`SYSTEM_HIDDEN_COLUMNS`)**：
   - 强制过滤 `ctid`, `xmin`, `xmax`, `cmin`, `cmax`, `tableoid`, `xc_node_id`, `gs_tuple_id`, `tid`, `rowid` 以及 `........pg.dropped*`，防止 GaussDB/DWS 系统隐藏列混入 `SELECT` 或自动建表 DDL。
2. **双引擎自动识别与系统 Schema 过滤**：
   - `SELECT version()` 含 `gaussdb` / `dws` / `opengauss` 识别为 `DWS`，否则为 `PG`。
   - `list_schemas` 过滤 `pg_temp*`, `pg_toast*`, `pg_catalog`, `information_schema`, `cstore`, `dbms_om`, `dbe_perf`, `pkg_service`, `snapshot`, `dbe_pldeveloper`，且 `public` 置顶。
3. **服务端容量探测与智能并发推荐算法**：
   - 探测指标：`max_connections`, `active_connections` (`pg_stat_activity`), `free_connections`, `shared_buffers`, `maintenance_work_mem`, `max_worker_processes`, 以及 DWS 专属 `dws_dn_count` (`SELECT COUNT(*) FROM pgxc_node WHERE node_type = 'D'`)。
   - 推荐公式：
     - `db_conn_cap = max(2, min(src_free, tgt_free) // 4)`（连接池占用不超过空闲连接 25%）；
     - 同实例直传：`rec_concurrency = min(16, max(4, dn_count*2 or tgt_workers), db_conn_cap)`；
     - 跨库流式：`rec_concurrency = min(min(8, max(2, CPU_COUNT-2)), min(12, max(2, dn_count or tgt_workers), db_conn_cap))`；
     - `rec_shards = max(16, rec_concurrency * 8)`，`rec_chunk_kb = 512`。
4. **类型映射规则（v5.0 现有规则）**：
   - `DWS -> PG`：`nvarchar2* -> varchar*`、`varchar2* -> varchar*`、`smalldatetime -> timestamp(0) without time zone`、`tinyint -> smallint`、`blob|raw -> bytea`、`clob -> text`、`int16* -> numeric(38,0)`。
   - `PG -> DWS`：`uuid -> varchar(64)`。
   - 自动建表目标为 DWS 时追加 `DISTRIBUTE BY HASH ("{matched_dk}")`；若执行失败（如不兼容分布键类型），回滚后自动回退为无 `DISTRIBUTE BY` 语句重试。
5. **索引与约束生命周期保护**：
   - 区分主键/唯一约束（`pg_constraint` `contype IN ('p','u')`）与普通二级索引（`pg_indexes` 排除同名约束索引）。
   - 卸载顺序：**先删二级索引，再删约束**；重建顺序：**先建约束，再建二级索引**（避免重复建索引或依赖冲突）。
   - 重建会话调优：`autocommit = True`，执行 `SET maintenance_work_mem = '2GB'`、`SET max_parallel_maintenance_workers = 4`（不兼容则跳过），完成后恢复 `autovacuum` 并执行 `ANALYZE`。
6. **主从 WAL 延迟探测与 3 秒节流**：
   - 优先 PG 10+ `pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)`，异常时回滚并降级为 DWS / PG 9.x `pg_xlog_location_diff(pg_current_xlog_location(), replay_location)`。
   - 编排器侧加锁缓存 `3.0s` TTL；超过阈值 GB 时，分片间进入 5 秒等待循环（拆成 10 次 `0.5s` 可中断休眠，响应暂停/中止信号）。
7. **服务端后台会话雷达 (`query_server_side_active_sessions`)**：
   - 优先 `pg_stat_activity LEFT JOIN pg_stat_progress_copy` 读取 `tuples_processed` / `bytes_processed` / `wait_event_type:wait_event`；若目标为 DWS 或低版本 PG 不支持该视图，自动降级为仅查 `pg_stat_activity` + `a.waiting`。
   - 支持一键 `pg_cancel_backend(pid)` 与 `pg_terminate_backend(pid)`。

---

### 1.4 本地 BFF 安全模型与完整 REST API 契约 (`core/api_server.py`)

#### 安全中间件基线
- **绑定地址**：严格 `("127.0.0.1", port)`。
- **密钥加载链**：环境变量 `MIGRATOR_SECRET_KEY`（≥32 字节）→ 本地文件 `.migrator_session.secret`（`chmod 0600`）→ 内存临时 CSPRNG。
- **会话与 CSRF**：`GET` 自动签发 Cookie `migrator_sid=<token_urlsafe(32)>; HttpOnly; SameSite=Strict; Path=/; Max-Age=43200`；`csrf_token = HMAC-SHA256(secret, sid)`；所有 `POST` 必须校验 `X-CSRF-Token`（恒定时间比对 `hmac.compare_digest`），否则 `403`。
- **HTTP 安全头**：严格 `CSP (default-src 'self'; object-src 'none'; frame-ancestors 'none')`、`X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Permissions-Policy`、API 响应 `Cache-Control: no-store`。
- **滥用与越界防护**：内存滑窗限流（`GET 240次/10s`，`POST 80次/10s`）、JSON 请求体上限 `2MB`、静态文件 `os.path.realpath` 目录越界校验、本地备份/还原目录拒绝含 `..` 路径段。

#### 完整 API 接口清单（共 17 个端点）

| Method | Endpoint | 核心职责 | 请求载荷 / 查询参数 | 成功响应关键字段 (`ok: true`) |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/api/bootstrap` | 首屏全量初始化 | 无 | `csrf_token`, `cpu_count`, `default_backup_dir`, `connections`, `session`, `telemetry`, `logs`, `log_seq`, `shards_version`, `job_meta`, `shards` |
| `GET` | `/api/connections` | 获取脱敏连接列表 | 无 | `connections[]`（不含密码，含 `has_password`） |
| `GET` | `/api/telemetry` | 900ms 增量遥测轮询 | `?since_log=&shards_version=` | `telemetry`, `logs[]`(增量), `log_seq`, `shards_version`, `shards[]`(仅版本号变更时下发) |
| `GET` | `/*` | 静态资源服务 | 静态文件路径 | `web/` 对应文件 |
| `POST` | `/api/connections/save` | 新增/更新连接 | `id?, name, db_type, host, port, dbname, schema, user, password?, clear_password?` | `connection`, `connections[]` |
| `POST` | `/api/connections/delete` | 删除连接 | `id` | `connections[]` |
| `POST` | `/api/connections/test` | 单端连接测试 + Schema + 容量探测 | `conn_id` 或内联连接字段 | `version`, `detected_type`, `schemas[]`, `capacity` |
| `POST` | `/api/connections/probe_pair` | 双端容量评估与最佳并发推荐 | `source, target, prefer_server_side_sql` | `src_cap`, `tgt_cap`, `src_schemas`, `tgt_schemas`, `recommendation` |
| `POST` | `/api/metadata/tables` | 毫秒级加载 Schema 表清单 | `conn_id/内联, schema` | `schema`, `tables[]`, `duration_ms` |
| `POST` | `/api/metadata/column_mapping` | 源目列对齐 + 分布键探测 + DDL 预览 | `source, target, source_schema, source_table, target_schema, target_table` | `mapping` (`target_exists, dist_key, pk_col, recommended_col, recommended_mode, mapping_rows[], ddl_preview`) |
| `POST` | `/api/sharding/preview` | 预览分片 WHERE SQL 列表 | `source, source_schema, source_table, shard_params` | `count`, `clauses[]` |
| `POST` | `/api/jobs/start` | 异步启动同步/备份/还原作业 | `job_mode, retry_failed_only, force_new, source, target, *schema/*table, local_dir, shard_params, tuning_params, column_pairs, ui_session` | `ok: true` |
| `POST` | `/api/jobs/stop` | 双级停止任务 | `mode: "SAFE" \| "FORCE"` | `ok: true` |
| `POST` | `/api/jobs/clear_logs` | 清空内存日志缓冲 | `{}` | `ok: true` |
| `POST` | `/api/jobs/gc` | 触发内存回收（Rust 中可映射为内存诊断/统计） | `{}` | `collected` |
| `POST` | `/api/jobs/restore_indexes` | 后台手动恢复目标表备份索引 | `target, target_schema, target_table` | `message` |
| `POST` | `/api/radar/query` | 查询服务端活跃会话与 WAL 延迟 | `connection, include_all` | `rows[]`, `wal_lag_bytes`, `endpoint_label` |
| `POST` | `/api/radar/cancel_pid` | 中断查询或杀死服务端会话 | `connection, pid, terminate` | `cancelled` |
| `POST` | `/api/session/save` | 持久化 UI 表单会话（自动脱敏密码） | UI 表单状态字典 | `ok: true` |

---

### 1.5 现有代码深度审计：缺陷、隐患与架构债清单

> **对 Antigravity 的指令**：在 Rust 重构时，**严禁照搬以下缺陷**，必须按表中“Rust 重构根治方案”直接修复。

| # | 严重度 | 源码定位 | 问题描述与根因 | Rust 重构根治方案 |
| :--- | :---: | :--- | :--- | :--- |
| 1 | **高** | `core/state_store.py:60-62` & `requirements.txt` | `cryptography` 未写入 `requirements.txt`，导致 `_CredentialVault` 在标准安装下静默降级为 **`b64:v1:` 明文 Base64 编码**！ | 纯 Rust 内置 `chacha20poly1305` / `aes-256-gcm` + `argon2`（或 OS Keychain 集成），**彻底移除任何明文/Base64 降级路径**。 |
| 2 | **高** | `core/state_store.py` & `core/db_engine.py` | 缺少银行业合规要求的 **`PROD`/`UAT`/`DEV` 环境标签、驱动层只读保护锁及 `audit_logs` 审计表**（仅在 `agy_banking_toolbox_starter` 蓝图中提及，代码未实现）。 | 作为 `migrator-store` 与 `migrator-spi` 一等公民实现：连接强制带 `env_tag` 与 `readonly_lock`，写操作经过 `WriteGuard` 门禁并强制写入 `audit_logs`。 |
| 3 | **高** | `core/state_store.py:461-484` | `compute_job_signature` **未包含源/目标连接标识（host/port/dbname/conn_id）**！不同集群的同名 `schema.table` 会发生 `job_id` 冲突并误用断点。 | 签名输入纳入 `source_endpoint_fingerprint`、`target_endpoint_fingerprint`、`target_dialect` 及行级转换/脱敏配置哈希。 |
| 4 | **高** | `core/db_engine.py:656-686, 765, 791, 959, 983` & `core/sharding.py:28, 47, 102` | 标识符引号拼接不一致，多处直接 `f'"{ident}"'` 未转义内部双引号 `"` 为 `""`，遇到特殊表名/列名存在语法错误或 SQL 注入风险。 | 所有 SQL 生成统一通过 `Dialect::quote_ident(&self, ident: &str)`；并按不同数据库规范分别处理（PG/Oracle `"`、MySQL `` ` ``、MSSQL `[...]`）。 |
| 5 | **中** | `core/orchestrator.py:430` & `core/api_server.py:565` | `is_running` 为普通布尔值，检查与置位之间存在 **TOCTOU 竞态**；同时多处 `_complete_active_shard(..., self._completed_shards + 1)` 在锁外读取计数。 | 使用 `AtomicBool::compare_exchange` 或 `tokio::sync::Mutex<Option<RunningJobHandle>>` 保证单作业互斥（并预留多作业并发队列架构）。 |
| 6 | **中** | `core/stream_pipe.py:66, 222, 254` | 行数统计依赖 `block.count(b"\n")`，当 CSV 文本字段内含引号包裹的换行符（`"line1\nline2"`）时，**统计行数虚高**。 | Fast Path 使用轻量级 CSV 引号状态机（1 字节状态变量）精确计数；Heterogeneous Path 直接累加 `RecordBatch::num_rows()`。 |
| 7 | **中** | `core/orchestrator.py:526-529` | `retry_failed_only=True` 与 `False` 行为实质相同（因 `find_or_create_job` 已将 `RUNNING` 转为 `FAILED`，剩下非 `SUCCESS` 全是 `PENDING`/`FAILED`）。 | 明确语义区分：`Start/Resume`（跑 `PENDING + FAILED`）、`RetryFailedOnly`（仅重跑 `FAILED`）、`ForceNew`（清空重建）。 |
| 8 | **中** | `core/orchestrator.py:1054-1106` | `LOCAL_RESTORE` 直接取目录里第一个 `table_metadata_*.json`，若目录中备份了多张表会读错元数据；且不支持 `target_pre_action` 与自定义列映射。 | 本地归档引入统一 `manifest.json`（绑定表元数据、分片清单、校验和、压缩格式、源方言），并将本地目录抽象为标准 `LocalFileConnector`。 |
| 9 | **中** | `core/api_server.py:669` | `/api/jobs/restore_indexes` 写死仅在 `APP_DIR` 查找备份文件，不支持自定义目录或列出所有可恢复的备份文件。 | 将索引备份元数据持久化存入 SQLite `index_backups` 表（同时导出 JSON 副本），提供列表查询与一键恢复接口。 |
| 10 | **低** | `core/db_engine.py:317` | DWS 分布键探测仅调用 `pg_catalog.getdistributekey(c.oid)`，缺少 `pgxc_class` 系统表回退，部分版本可能失败。 | DWS 连接器实现三级回退：`getdistributekey(c.oid)` → `pgxc_class` (`pclocatortype='H'`, `pcattnum`) → 主键 → 首列。 |
| 11 | **架构** | `core/sharding.py` & `core/db_engine.py` | **全面强耦合 PG/DWS**：`COPY ... FORMAT csv`、`hashtext()`、`pg_class`、仅 8 条硬编码类型替换规则，无法直接扩展至 MySQL/Oracle/MSSQL/DM8/ClickHouse。 | 引入本文档第二、三部分的 **Trait SPI + CanonicalType IR + 四层自适应数据通道**。 |
| 12 | **架构** | `core/orchestrator.py` + `psycopg2` | Python GIL + 同步阻塞驱动（每个分片需 2 个 OS 线程）+ 手动 `gc.collect()`；缺乏迁移后自动数据核对（行数/SUM/Hash 轧差）。 | Rust `tokio` 异步零 GC 流式通道 + 内置可选 Post-Transfer 轧差核对引擎。 |

---

## 第二部分：Rust 重构总体架构设计 (To-Be Rust Architecture)

### 2.1 技术栈选型（内网离线编译友好、零外部运行时依赖）

| 层级 | 推荐 Rust Crate | 选型理由与工程约束 |
| :--- | :--- | :--- |
| **异步运行时** | `tokio` (`rt-multi-thread`, `macros`, `sync`, `time`, `signal`, `fs`) | 业界标准异步运行时；搭配 `tokio_util::sync::CancellationToken` 实现树状双级取消 |
| **本地 BFF HTTP 服务** | `axum` + `tower-http` + `rust-embed` | 高性能、类型安全路由；`rust-embed` 在编译期将 `web/` 全部嵌入二进制，彻底告别 `_MEIPASS` 解压；支持原生 SSE (`/api/events`) + REST |
| **桌面壳（可选）** | 默认自动唤起系统浏览器；可选 `wry` + `tao`（通过 feature `desktop-webview` 开关） | 保持无头 CLI、纯浏览器模式、原生轻量桌面壳三合一，不强绑重型 Electron |
| **本地状态库** | `rusqlite` (`bundled`) 或 `sqlx` (sqlite) | `rusqlite` 带 `bundled` 特性直接静态链接 SQLite 3，无目标机 `.dll/.so` 依赖；WAL 模式 + 单写池或专用 actor 线程 |
| **凭据加密与安全** | `chacha20poly1305` (或 `aes-gcm`) + `hmac` + `sha2` + `rand` + `zeroize` | 100% 纯 Rust 密码学，无 OpenSSL 系统库依赖；密码内存类型实现 `ZeroizeOnDrop` 防内存残留 |
| **压缩与归档** | `flate2` (Gzip)、`zstd` (高压缩比极速归档)、`parquet` + `arrow`（可选 feature） | 比 Python `gzip` 快 3~8 倍，支持多线程分片压缩与现代列式归档 |
| **序列化与配置** | `serde` + `serde_json` + `toml` + `clap` (CLI) | 统一支持 Web 工作台与无人值守 CLI 跑批 (`migrator run --job task.toml`) |
| **日志与可观测性** | `tracing` + `tracing-subscriber` + 自定义环形内存 Layer | 同一套结构化日志同时输出到控制台、本地轮转文件及 Web 实时监控环形缓冲区 |
| **PostgreSQL / DWS 驱动** | `tokio-postgres` (+ `postgres-native-tls` / `tokio-postgres-rustls`) | 原生支持 `copy_out` / `copy_in` 异步流与 **`Client::cancel_token()`（原生带外 `PQcancel`）**；需针对 GaussDB/DWS 鉴权与协议差异做适配封装（见 3.5 节） |
| **异构数据库驱动** | `sqlx-mysql` / `mysql_async`（MySQL系）、`tiberius`（MSSQL纯Rust）、`clickhouse`（ClickHouse HTTP/Native）、`oracle` / `sibyl`（Oracle OCI，可选 feature）、`odbc-api`（DM8/DB2/通用兜底，可选 feature） | **全部通过 Cargo feature 按需编译**，避免不需要 OCI/ODBC 的构建被 C 客户端库卡住 |

---

### 2.2 Cargo Workspace 模块分层拓扑

```mermaid
flowchart TD
    App["bins/migrator-app\n(CLI + 本地Server + 可选WebView壳)"]
    Server["crates/migrator-server\n(Axum 127.0.0.1 BFF / CSRF / CSP / SSE / rust-embed)"]
    Orch["crates/migrator-orchestrator\n(作业状态机 / 双级取消树 / 并发调度 / 遥测 / 审计 / 轧差)"]
    Pipe["crates/migrator-pipeline\n(四层自适应数据通道 / 有界背压 / 流式脱敏与清洗算子)"]
    Shard["crates/migrator-sharding\n(智能分片规划器: Hash / Numeric / Time / Partition / Rowid / Custom)"]
    Types["crates/migrator-type-system\n(CanonicalType IR / 跨库类型映射矩阵 / DDL 生成与比对)"]
    Store["crates/migrator-store\n(SQLite WAL / AEAD Vault / 断点续传 / 索引备份 / 审计日志)"]
    SPI["crates/migrator-spi\n(核心 Trait 定义 / DialectCapabilities / ConnectorRegistry)"]
    Model["crates/migrator-model\n(领域模型 / 统一错误枚举 / Zeroize 凭据结构)"]

    subgraph Connectors["crates/connectors/* (可插拔异构方言连接器)"]
        C_PG["connector-postgres"]
        C_DWS["connector-dws\n(复用 PG 线协议 + GaussDB 方言)"]
        C_MY["connector-mysql\n(MySQL / MariaDB / TiDB / OB-MySQL)"]
        C_ORA["connector-oracle\n(Oracle / OB-Oracle / DM8)"]
        C_MS["connector-mssql\n(SQL Server TDS)"]
        C_CH["connector-clickhouse"]
        C_ODBC["connector-odbc\n(信创/遗留库通用兜底)"]
        C_FS["connector-local-file\n(CSV / Gzip / Zstd / Parquet)"]
    end

    App --> Server
    App --> Orch
    App --> Connectors
    Server --> Orch
    Server --> Store
    Server --> SPI
    Orch --> Pipe
    Orch --> Shard
    Orch --> Types
    Orch --> Store
    Orch --> SPI
    Pipe --> SPI
    Pipe --> Types
    Shard --> SPI
    Types --> Model
    Store --> Model
    SPI --> Model
    Connectors --> SPI
    Connectors --> Types
```

#### 目录结构规范

```text
rust_hetero_migrator/
├── Cargo.toml                         # Workspace 根配置 + 统一依赖版本 [workspace.dependencies]
├── GEMINI.md                          # Antigravity 项目根规则
├── web/                               # 零构建原生前端（由 migrator-server 通过 rust-embed 编译期嵌入）
│   ├── index.html
│   ├── styles.css
│   └── app.js
├── bins/
│   └── migrator-app/                  # 唯一可执行二进制入口（Web工作台模式 + Headless CLI 模式）
└── crates/
    ├── migrator-model/                # 纯领域数据结构、错误定义、环境标签与脱敏凭据
    ├── migrator-spi/                  # 异构数据库插件 SPI Traits 与 ConnectorRegistry
    ├── migrator-type-system/          # CanonicalType IR、类型转换矩阵、DDL 生成与 Schema Diff
    ├── migrator-sharding/             # 多策略智能分片规划器
    ├── migrator-pipeline/             # 四层自适应数据通道、有界内存背压、流式清洗/脱敏算子
    ├── migrator-store/                # SQLite WAL 状态库、AEAD 凭据库、断点续传、审计日志
    ├── migrator-orchestrator/         # 并发调度编排器、双级取消、WAL/复制延迟限流、数据轧差
    ├── migrator-server/               # Axum 本地 BFF（127.0.0.1、CSRF、CSP、REST + SSE）
    └── connectors/
        ├── connector-postgres/
        ├── connector-dws/
        ├── connector-mysql/
        ├── connector-oracle/          # feature-gated
        ├── connector-mssql/           # feature-gated
        ├── connector-clickhouse/      # feature-gated
        ├── connector-odbc/            # feature-gated
        └── connector-local-file/      # 统一归档备份与还原端点
```

---

### 2.3 安全合规、凭据保险箱与状态库升级设计 (`migrator-store`)

1. **增强版连接模型 (`ConnectionProfile`)**：
   - 新增字段：`db_kind: DbKind`（枚举：`Dws`, `Postgres`, `Mysql`, `Tidb`, `OceanBaseMysql`, `OceanBaseOracle`, `Oracle`, `Dm8`, `Kingbase`, `SqlServer`, `ClickHouse`, `Odbc`, `LocalFile`）；
   - 新增字段：`env_tag: EnvTag`（`Prod | Uat | Dev`，默认 `Dev`）；
   - 新增字段：`readonly_lock: bool`（当 `env_tag == Prod` 时 UI 默认强制开启，允许显式二次解锁或保持只读）；
   - 新增字段：`options_json: serde_json::Value`（承载各数据库异构参数：SSL 模式、字符集 `GBK/UTF8`、Oracle `service_name/sid`、DWS 鉴权模式、超时参数、额外连接属性）。
2. **驱动层只读门禁 (`WriteGuard`)**：
   - 在 `ConnectorRegistry::open_writer` / `execute_ddl` / `run_pre_action` 入口统一校验：
     `if profile.readonly_lock || (profile.env_tag == EnvTag::Prod && !job.explicit_prod_write_ack) { return Err(MigratorError::ReadOnlyGuardBlocked(...)); }`
   - 确保即便前端绕过或脚本误配，内核层也**物理拒绝向只读/生产受保护连接下发任何写 SQL**。
3. **无降级 AEAD 凭据库 (`CredentialVault`)**：
   - 密钥材料：32 字节主密钥（支持 OS Keyring 或本地 `0600` 密钥文件 `.migrator_vault.key`，密文格式 `aead:v2:<base64(12B_nonce || ciphertext || 16B_tag)>`，算法 `XChaCha20-Poly1305` 或 `ChaCha20-Poly1305`）。
   - 内存中的密码使用 `secrecy::SecretString`（内置 `ZeroizeOnDrop` 且 `Debug`/`Serialize` 自动脱敏为 `[REDACTED]`），**从类型系统层面杜绝密码泄漏进日志与 JSON 响应**。
4. **全量操作审计表 (`audit_logs`)**：
   - 记录字段：`id`, `timestamp`, `actor`, `conn_id`, `conn_name`, `env_tag`, `db_kind`, `action_type` (`JOB_START`, `DDL_CREATE`, `PRE_TRUNCATE`, `PRE_DROP`, `INDEX_DROP`, `INDEX_RESTORE`, `RADAR_CANCEL`, `RADAR_KILL`, `RECON_RUN`), `target_object`, `detail_json`, `status`, `duration_ms`, `error_msg`。
5. **SQLite 索引备份表 (`index_backups`)**：
   - 主键 `(conn_fingerprint, schema_name, table_name)`，存储 `constraints_json`、`indexes_json`、`updated_at`，卸载前做 **Merge-Union** 并原子更新事务，同时可选同步落盘 `index_backup_*.json` 供 DBA 手动审计。
6. **防碰撞作业签名 (`JobSignature`)**：
   - SHA-256 输入包含：`job_type`, `src_conn_fingerprint(db_kind, host, port, dbname)`, `src_schema.src_table`, `tgt_conn_fingerprint`, `tgt_schema.tgt_table`, `local_dir`, `shard_mode`, `where_clauses[]`, `column_mappings[]`（含目标列名与脱敏/转换表达式）。

---

### 2.4 Rust 并发与内存有界模型

```mermaid
flowchart LR
    subgraph Control["取消控制树 (tokio_util::CancellationToken)"]
        SafeTok["safe_stop_token\n(停止领取新分片)"]
        ForceTok["force_abort_token\n(子Token: 瞬断所有管道 + 触发全部 CancelHandle)"]
        SafeTok --> ForceTok
    end

    subgraph Workers["Semaphore 限流并发池 (permits = concurrency 1..32)"]
        W1["Shard Task #1"]
        W2["Shard Task #2"]
        WN["Shard Task #K"]
    end

    subgraph DataPlane["单分片有界背压管道 (无 GC, 精确内存封顶)"]
        SrcTask["Source Reader\n(async stream 或 spawn_blocking)"]
        Chan["tokio::sync::mpsc::channel(capacity)\n总内存 <= 48MB / concurrency"]
        TgtTask["Target Writer\n(async COPY / BulkLoad / File)"]
        SrcTask -->|"Bytes(512KB) 或 CanonicalBatch(4096行)"| Chan --> TgtTask
    end

    ForceTok -.->|"select! 立即中断"| SrcTask
    ForceTok -.->|"select! 立即中断 + ROLLBACK"| TgtTask
    ForceTok -.->|"并发调用 native cancel()"| CancelRegistry["ActiveCancelHandles\n(PG CancelToken / MySQL KILL QUERY / OCI Break)"]
```

- **彻底告别手动 GC**：Rust RAII 在分片结束时确定性释放所有 `Bytes` 缓冲区与连接句柄，无需 `gc.collect()` 或 `malloc_trim`。
- **异步驱动与阻塞 FFI 驱动并存**：`tokio-postgres`、`mysql_async`、`tiberius`、`clickhouse` 全异步零线程阻塞；Oracle OCI 与 ODBC 驱动封装在 `tokio::task::spawn_blocking` 中，通过 `tokio::sync::mpsc::Sender::blocking_send` 与异步管道无缝衔接，绝不饿死 Tokio Worker 线程。
- **实时遥测零锁竞争**：每个活跃分片的 `rows` 与 `bytes` 计数器使用 `Arc<AtomicU64>`（`Ordering::Relaxed`），高频写入零锁开销；前端 1Hz 轮询或 SSE 推送时仅做原子读取快照。

---

## 第三部分：异构数据库扩展架构 (Heterogeneous Database Architecture)

这是本次重构最核心的跃迁：**如何让原本只懂 DWS/PG 的工具，优雅地扩展为支持任意 `Source DB -> Target DB`（以及 `DB <-> Local File`）的异构平台，同时绝不牺牲同构极限速度？**

答案是三大核心支柱：
1. **分层的 SPI Trait 体系 + 能力协商 (`DialectCapabilities`)**；
2. **统一中间类型系统 (`CanonicalType` IR) 与可插拔方言映射矩阵**；
3. **四层自适应数据通道（Adaptive 4-Tier Data Plane）**。

---

### 3.1 核心 SPI Trait 体系设计 (`crates/migrator-spi`)

> **设计原则**：不要把所有数据库能力塞进一个巨型 `Database` Trait（否则 ClickHouse 或只读归档源被迫实现一堆 `unimplemented!()`）。按职责正交拆分为**必选基础 Trait + 可选能力 Trait（通过能力枚举或 `Option<&dyn ...>` 动态暴露）**。

```rust
// crates/migrator-spi/src/lib.rs  (供 Antigravity 直接参考的 Trait 蓝图)

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

/// 数据库方言能力位图：用于 UI 动态显隐选项、规划器选择最佳通道与分片策略
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DialectCapabilities {
    pub supports_schemas: bool,                // PG/DWS/Oracle/MSSQL=true; MySQL将Database映射为Schema
    pub supports_native_copy_wire: bool,       // PG/DWS COPY TO/FROM 零解析直通
    pub wire_family: Option<WireFamily>,       // e.g. Some(WireFamily::PgCopyCsv)
    pub supports_server_side_insert_select: bool,
    pub supports_transactional_ddl: bool,      // PG/DWS=true; MySQL/Oracle DDL会隐式提交!
    pub supports_unlogged_table: bool,         // 仅 PG/DWS
    pub supports_autovacuum_toggle: bool,      // 仅 PG/DWS
    pub supports_distribution_key: bool,       // DWS/Greenplum/OceanBase/ClickHouse
    pub supports_physical_rowid_sharding: bool,// Oracle ROWID / PG ctid
    pub supports_partition_sharding: bool,     // 分区表元数据切分
    pub supports_replication_lag_probe: bool,  // PG/DWS WAL lag, MySQL Seconds_Behind_Master
    pub supports_session_radar: bool,          // 活跃会话查看与取消/终止
    pub supports_out_of_band_cancel: bool,     // PQcancel / KILL QUERY / OCIBreak
    pub supports_bulk_load_api: bool,          // PG COPY / MySQL LOAD DATA / MSSQL BulkLoad / Oracle ArrayBind
}

/// 1. 插件工厂与注册中心入口（每种数据库实现一个 Connector）
#[async_trait]
pub trait DatabaseConnector: Send + Sync {
    fn db_kind(&self) -> DbKind;
    fn display_name(&self) -> &'static str;
    fn default_port(&self) -> u16;
    fn capabilities(&self) -> DialectCapabilities;
    fn dialect(&self) -> &dyn SqlDialect;
    fn type_mapper(&self) -> &dyn DialectTypeMapper;

    async fn test_connection(&self, cfg: &ResolvedConnectionConfig) -> Result<ConnectionTestResult>;
    async fn probe_capacity(&self, cfg: &ResolvedConnectionConfig) -> Result<ServerCapacity>;

    /// 返回元数据探针
    fn inspector(&self) -> &dyn MetadataInspector;
    /// 返回数据读端工厂
    fn reader_factory(&self) -> &dyn DataReaderFactory;
    /// 返回数据写端工厂（只读连接器如纯探查源可返回 None）
    fn writer_factory(&self) -> Option<&dyn DataWriterFactory>;
    /// 可选：同协议零解析快通道（如 PG <-> DWS COPY 字节流）
    fn raw_copy_bridge(&self) -> Option<&dyn RawWireCopySupport> { None }
    /// 可选：目标表写入优化钩子（索引卸除/重建、Autovacuum、UNLOGGED、ANALYZE）
    fn lifecycle_hooks(&self) -> Option<&dyn TargetLifecycleHooks> { None }
    /// 可选：复制延迟探针（用于防爆盘限流）
    fn lag_probe(&self) -> Option<&dyn ReplicationLagProbe> { None }
    /// 可选：后台会话雷达与 Kill
    fn session_radar(&self) -> Option<&dyn ServerSessionRadar> { None }
}

/// 2. SQL 方言语法抽象（标识符转义、分页、分片表达式、时间字面量、DDL 生成）
pub trait SqlDialect: Send + Sync {
    fn quote_ident(&self, ident: &str) -> String;
    fn qualify_table(&self, schema: &str, table: &str) -> String;
    fn hidden_system_columns(&self) -> &'static [&'static str];

    /// 生成跨库 Hash 取模谓词（屏蔽 hashtext / CRC32 / ORA_HASH / CHECKSUM 差异）
    fn hash_mod_predicate(&self, col_quoted: &str, num_shards: u32, remainder: u32) -> String;
    /// 生成带方言时间字面量的区间谓词（屏蔽 PG TIMESTAMP / Oracle TO_TIMESTAMP / MSSQL CONVERT 差异）
    fn time_range_predicate(&self, col_quoted: &str, start: &NaiveDateTime, end: &NaiveDateTime) -> String;
    /// 生成数值区间谓词
    fn numeric_range_predicate(&self, col_quoted: &str, start: i128, end: i128) -> String;
    /// 生成目标建表 DDL（包含方言特有后缀：DWS DISTRIBUTE BY、MySQL ENGINE/CHARSET、CH ORDER BY）
    fn generate_create_table_ddl(&self, spec: &TargetTableDdlSpec) -> Vec<String>;
}

/// 3. 元数据探针（严禁全表 COUNT(*)）
#[async_trait]
pub trait MetadataInspector: Send + Sync {
    async fn list_schemas(&self, cfg: &ResolvedConnectionConfig) -> Result<Vec<String>>;
    async fn list_tables_fast(&self, cfg: &ResolvedConnectionConfig, schema: &str) -> Result<Vec<TableSummary>>;
    async fn inspect_table_schema(&self, cfg: &ResolvedConnectionConfig, schema: &str, table: &str) -> Result<TableSchemaIR>;
    async fn query_numeric_bounds(&self, cfg: &ResolvedConnectionConfig, schema: &str, table: &str, col: &str) -> Result<Option<(i128, i128)>>;
    /// 高阶：获取分区列表或物理块切分范围（如 Oracle ROWID extents / PG 分区子表）
    async fn inspect_physical_splits(&self, _cfg: &ResolvedConnectionConfig, _schema: &str, _table: &str) -> Result<Vec<PhysicalSplit>> {
        Ok(vec![])
    }
}

/// 4. 异构统一批次读写器（Tier 3 通道核心）
#[async_trait]
pub trait ShardBatchReader: Send {
    /// 暴露底层异步取消句柄，供 Force Abort 毫秒级中断服务端查询
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>>;
    /// 拉取下一批标准化列式/行式数据（None 表示 EOF）
    async fn next_batch(&mut self) -> Result<Option<CanonicalBatch>>;
    async fn close(self: Box<Self>) -> Result<()>;
}

#[async_trait]
pub trait ShardBatchWriter: Send {
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>>;
    async fn write_batch(&mut self, batch: CanonicalBatch) -> Result<WriteMetrics>;
    async fn commit(self: Box<Self>) -> Result<WriteMetrics>;
    async fn rollback(self: Box<Self>) -> Result<()>;
}

/// 5. 原生带外取消句柄（PG PQcancel / MySQL KILL QUERY / Oracle OCIBreak / MSSQL Attention）
#[async_trait]
pub trait NativeCancelHandle: Send + Sync {
    async fn cancel(&self) -> Result<()>;
}

/// 6. 目标表写入优化与索引生命周期钩子
#[async_trait]
pub trait TargetLifecycleHooks: Send + Sync {
    async fn execute_pre_action(&self, cfg: &ResolvedConnectionConfig, schema: &str, table: &str, action: TargetPreAction, ddl_if_recreate: Option<&[String]>) -> Result<()>;
    async fn fetch_indexes_and_constraints(&self, cfg: &ResolvedConnectionConfig, schema: &str, table: &str) -> Result<IndexBackupPayload>;
    async fn drop_indexes_and_constraints(&self, cfg: &ResolvedConnectionConfig, payload: &IndexBackupPayload, log: &LogSink) -> Result<()>;
    async fn rebuild_indexes_and_constraints(&self, cfg: &ResolvedConnectionConfig, payload: &IndexBackupPayload, log: &LogSink) -> Result<()>;
    async fn toggle_bulk_load_mode(&self, cfg: &ResolvedConnectionConfig, schema: &str, table: &str, enable: bool, log: &LogSink) -> Result<BulkModeGuardState>;
    async fn analyze_table(&self, cfg: &ResolvedConnectionConfig, schema: &str, table: &str, log: &LogSink) -> Result<()>;
}
```

---

### 3.2 统一中间类型系统 (`CanonicalType` IR) 与跨库 DDL 引擎 (`crates/migrator-type-system`)

异构迁移最大的暗坑是**类型精度丢失、语义漂移和方言专有语法**。绝不能做 `N × N` 的两两硬编码映射，必须采用 **`Source Dialect -> CanonicalType (星型中心 IR) -> Target Dialect`**（复杂度从 `O(N^2)` 降为 `O(2N)`），同时保留**原生态类型字符串 (`raw_source_type`)** 用于同源无损透传。

#### 3.2.1 `CanonicalType` 中间表示核心枚举

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CanonicalType {
    // 布尔与整数
    Boolean,
    Int8, Int16, Int32, Int64, Int128,
    UInt8, UInt16, UInt32, UInt64,           // MySQL UNSIGNED / ClickHouse UInt*

    // 浮点与金融高精度定点小数（银行业核心：严禁将 Decimal 静默转 Float！）
    Float32, Float64,
    Decimal { precision: Option<u16>, scale: Option<i16> },

    // 字符串（区分定长/变长/无限长，保留字符长度语义 vs 字节长度语义）
    Char { length: Option<u32>, byte_semantics: bool },
    Varchar { length: Option<u32>, byte_semantics: bool },
    Text,                                    // CLOB / LONGTEXT / NVARCHAR(MAX)

    // 二进制
    Binary { length: Option<u32> },
    Varbinary { length: Option<u32> },
    Blob,                                    // BYTEA / BLOB / VARBINARY(MAX)

    // 日期时间（显式区分是否含时间部分、秒小数精度、是否带时区）
    Date,                                    // 注意: Oracle DATE 实际含时分秒，需按配置映射为 Timestamp(0)
    Time { scale: Option<u8>, with_tz: bool },
    Timestamp { scale: Option<u8>, with_tz: bool },
    Interval,

    // 半结构化与扩展类型
    Uuid,
    Json { binary: bool },                   // json vs jsonb
    Xml,
    Inet,
    Array(Box<CanonicalType>),

    // 兜底保留：未识别类型原样携带来源方言与类型文本，供 UI 标黄人工确认
    Opaque { source_dialect: DbKind, raw_type: String },
}
```

#### 3.2.2 典型异构数据库类型映射参考矩阵

| CanonicalType | PostgreSQL | Huawei DWS (GaussDB) | MySQL / TiDB / OB-MySQL | Oracle / DM8 / OB-Oracle | SQL Server | ClickHouse |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `Boolean` | `boolean` | `boolean` | `tinyint(1)` | `NUMBER(1)` | `bit` | `Bool` |
| `Int16 / Int32 / Int64` | `smallint / integer / bigint` | `smallint / integer / bigint` | `smallint / int / bigint` | `NUMBER(5) / NUMBER(10) / NUMBER(19)` | `smallint / int / bigint` | `Int16 / Int32 / Int64` |
| `UInt64` | `numeric(20,0)` ⚠️ | `numeric(20,0)` ⚠️ | `bigint unsigned` | `NUMBER(20)` | `decimal(20,0)` ⚠️ | `UInt64` |
| `Decimal(p,s)` | `numeric(p,s)` | `numeric(p,s)` | `decimal(p,s)` | `NUMBER(p,s)` | `decimal(p,s)` | `Decimal(p,s)` |
| `Varchar(n)` | `varchar(n)` | `varchar(n)` | `varchar(n)` (超65535B转`text`) | `VARCHAR2(n CHAR)` (超4000转`CLOB`) | `nvarchar(n)` (超4000转`nvarchar(max)`) | `String` |
| `Text` | `text` | `text` (兼容 `clob`) | `longtext` | `CLOB` | `nvarchar(max)` | `String` |
| `Blob` | `bytea` | `bytea` (兼容 `blob`) | `longblob` | `BLOB` | `varbinary(max)` | `String` |
| `Date` | `date` | `date` | `date` | `DATE` | `date` | `Date32` |
| `Timestamp(s, false)` | `timestamp(s)` | `timestamp(s)` | `datetime(s)` (最大6) | `TIMESTAMP(s)` | `datetime2(s)` | `DateTime64(s)` |
| `Timestamp(s, true)` | `timestamptz(s)` | `timestamptz(s)` | `timestamp(s)` ⚠️范围限制 | `TIMESTAMP(s) WITH TIME ZONE` | `datetimeoffset(s)` | `DateTime64(s, 'UTC')` |
| `Uuid` | `uuid` | `varchar(64)` | `char(36)` | `VARCHAR2(36)` | `uniqueidentifier` | `UUID` |
| `Json` | `jsonb` / `json` | `json` / `text` | `json` | `CLOB` / `JSON` (21c+) | `nvarchar(max)` | `String` / `JSON` |

#### 3.2.3 银行业异构 DDL 高危陷阱防护（必须在 `TypeMapper` 中显式诊断）
1. **Oracle `DATE` 陷阱**：Oracle `DATE` 包含 `YYYY-MM-DD HH24:MI:SS`！映射到 PG/DWS/MySQL 时，默认应映射为 `timestamp(0)`（而非 `date`，否则时分秒会被静默截断），并提供配置项切换。
2. **Oracle `NUMBER` 无精度陷阱**：无参数的 `NUMBER` 默认映射为 `numeric`（PG/DWS）或 `decimal(38,10)`（MySQL/MSSQL），并在字段映射 UI 中标记 `PrecisionAdjusted` 警告。
3. **字符 vs 字节长度陷阱**：Oracle `VARCHAR2(100 BYTE)` / DWS UTF-8 中文占 3 字节与 `CHAR` 语义差异，建表转换时按系数或 `CHAR` 语义提示扩容，避免 `value too long for type character varying` 中途中断。
4. **PG/DWS 拒绝 `0x00` NUL 字节**：Oracle / MySQL / SQL Server 的字符串字段中可能混入 `\0` 字符，直接写入 PG/DWS 会触发 `invalid byte sequence for encoding "UTF8": 0x00`。管道层必须提供可选的 `StripNulBytes` 流式清洗算子！
5. **Oracle 空串 `''` 等价 `NULL`**：Oracle 向非空 `NOT NULL` 的 PG/MySQL 列迁移，或 PG/MySQL 空串向 Oracle `NOT NULL` 迁移时，需在诊断与转换器中给出明确告警与策略选项。
6. **目标表特有存储子句保留**：
   - 目标为 **DWS** 时：支持生成 `DISTRIBUTE BY HASH(...)` / `REPLICATION`、`WITH (ORIENTATION = COLUMN | ROW, COMPRESSION = LOW | MIDDLE)` 及中文 `COMMENT ON COLUMN`。
   - 目标为 **MySQL/TiDB** 时：支持 `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`。
   - 目标为 **ClickHouse** 时：自动根据主键或首列生成 `ENGINE = MergeTree() ORDER BY (...)`，可空列自动包裹 `Nullable(T)`。

---

### 3.3 四层自适应数据通道架构 (Adaptive 4-Tier Data Plane)

为了同时兼顾 **DWS ⇄ PG 十亿行级极限速率** 和 **任意异构库通用迁移能力**，引入 **Transfer Planner（传输规划器）**，在作业启动前根据源目 `DialectCapabilities` 和是否开启行级转换/脱敏算子，自动选择最高效的数据通道：

```mermaid
flowchart TD
    Start["作业规划器 (TransferPlanner)"] --> Q1{"是否同实例\n且 prefer_server_side_sql\n且无客户端脱敏算子?"}
    Q1 -->|是| T1["Tier 1: 服务端内直传\nINSERT INTO tgt SELECT ... WHERE shard\n(0 网卡流量, 0 本地CPU)"]
    Q1 -->|否| Q2{"源目属于同一 WireFamily\n(如 DWS ⇄ PG 均支持 PgCopyCsv)\n且无跨库清洗/脱敏算子?"}
    Q2 -->|是| T2["Tier 2: 零解析字节直通管道 (RawBytePipe)\nCOPY TO STDOUT -> 512KB Bytes 有界通道 -> COPY FROM STDIN\n(完全保留 v5.0 极限吞吐, 零字段反序列化开销)"]
    Q2 -->|否| Q3{"目标端为本地归档\n或超大规模外部装载器 (OBS/GDS/S3)?"}
    Q3 -->|本地文件| T3F["LocalFileConnector\n(CSV / Gzip / Zstd / Parquet)\n作为标准 Source 或 Sink 接入 Tier 2 或 Tier 3"]
    Q3 -->|异构数据库直传| T3["Tier 3: 异构类型化列式批次通道 (CanonicalBatch Pipe)\nSource Reader -> CanonicalBatch (4096行/批) ->\n[可选算子链: 字符集转码 / 0x00清洗 / 银行业脱敏] ->\nTarget Bulk Writer (COPY / LOAD DATA / ArrayBind / TDS BulkLoad)"]
    Q3 -->|云数仓外部装载扩展| T4["Tier 4 (预留扩展口): External Stage Loader\n导出至本地/OBS/S3 -> 触发 DWS GDS / ClickHouse S3 / Snowflake COPY"]
```

#### `CanonicalBatch` 内存结构设计（Tier 3 高吞吐关键）
- **严禁每行用 `Vec<HashMap<String, Value>>`（内存碎片大、CPU 慢 10 倍）**！
- 采用**列式紧凑布局 (`ColumnarBatch`)**（或直接复用 `arrow-array::RecordBatch`）：
  ```rust
  pub struct CanonicalBatch {
      pub schema: Arc<BatchSchema>,      // 列名 + CanonicalType 列表（全作业共享 Arc）
      pub row_count: usize,              // 默认 4,096 ~ 16,384 行/批，视行宽自适应
      pub columns: Vec<ColumnVector>,    // 按列连续存储（Int64Vec / Decimal128Vec / StringOffsets+Buffer / ValidityBitmap）
      pub estimated_bytes: usize,        // 用于精确控制有界内存背压（按字节数而非仅按批次数）
  }
  ```
- **天然适配银行业脱敏算子（`RowTransformPipeline`）**：
  - 在 Tier 3 通道中，对指定列直接向量化执行脱敏算子（如：`MaskPhone`, `MaskIdCard`, `MaskBankCard`, `Sha256SaltHash`, `NumericPerturb`, `ConstantReplace`, `StripNulByte`, `GbkToUtf8`）；
  - 若在 Tier 2（PG/DWS 间）开启脱敏，优先**下推到源端 SQL 投影表达式**（如 `SELECT left(mobile,3)||'****'||right(mobile,4) AS mobile`），让敏感明文数据根本不出源库，且仍走 Tier 2 零解析极速通道！

---

### 3.4 异构数据库智能分片矩阵 (`crates/migrator-sharding`)

所有分片策略最终输出统一的 `Vec<ShardPlan>`，支持 `Predicate(String)`（WHERE 条件）或 `SourceSpec`（分区名、文件名或物理块范围）：

```rust
pub enum ShardStrategy {
    HashMod { column: Option<String>, num_shards: u32, include_nulls: bool, base_filter: Option<String> },
    NumericRange { column: String, num_shards: u32, include_nulls: bool, quantile_sampling: bool },
    TimeRange { column: String, start: NaiveDateTime, end: NaiveDateTime, granularity: TimeGranularity },
    PartitionSplit { partitions: Option<Vec<String>> },   // 新增：按原生表分区直接并发
    PhysicalRange { num_shards: u32 },                    // 新增：Oracle ROWID Extents / PG ctid 页切分
    CustomWhere { clauses: Vec<String>, auto_split_col: Option<String>, auto_split_shards: u32 },
    FileShards { manifest_or_dir: PathBuf },              // 统一本地文件还原分片
}
```

#### 跨数据库 `HashMod` 表达式生成矩阵（由各 `SqlDialect::hash_mod_predicate` 实现）

| 数据库方言 | Hash 取模 WHERE 表达式（防负数溢出 + 支持任意列类型） | 备注 |
| :--- | :--- | :--- |
| **PostgreSQL / DWS / Kingbase** | `MOD(ABS(hashtext({col}::text)::bigint), {N}) = {r}` | 完全兼容 v5.0 |
| **MySQL / MariaDB / TiDB / OB-MySQL** | `MOD(CRC32(CAST({col} AS CHAR)), {N}) = {r}` | `CRC32` 返回无符号 32 位整型，零溢出且全版本内置 |
| **Oracle / OB-Oracle / DM8** | `ORA_HASH(TO_CHAR({col}), {N - 1}) = {r}` | `ORA_HASH(expr, max_bucket)` 原生返回 `0..max_bucket`，极致高效！ |
| **SQL Server** | `ABS(CAST(CHECKSUM({col}) AS BIGINT)) % {N} = {r}` | `CAST AS BIGINT` 防止 `INT32_MIN` 溢出 |
| **ClickHouse** | `modulo(cityHash64(toString({col})), {N}) = {r}` | 64 位无符号哈希，极低碰撞 |

#### 高阶异构分片能力（解决超大表无索引扫描痛点）
- **Oracle `ROWID` 物理块切分**：对无主键、无索引的十亿行 Oracle 表，查询 `dba_extents` / `user_extents` 利用 `DBMS_ROWID.ROWID_CREATE` 切分为互不重叠的 `ROWID BETWEEN :a AND :b` 物理块扫描，**彻底消除全表扫 N 遍的放大效应**！
- **PostgreSQL `ctid` 物理页切分**：查询 `pg_relation_size` / `relpages` 生成 `ctid >= '(p1,0)' AND ctid < '(p2,0)'`（仅适用静态/历史只读快照表，带安全提示）。
- **原生分区表分片**：直接从 `pg_inherits` / `information_schema.PARTITIONS` / `ALL_TAB_PARTITIONS` 读取分区列表，每个分区作为一个独立并发分片（甚至可直接按分区名路由 `PARTITION (p_202601)`，利用分区裁剪避免全表扫描）。

---

### 3.5 异构数据库驱动接入矩阵与工程陷阱备忘录

| 目标数据库 | Rust 驱动与协议 | 最快读取通道 | 最快写入通道 | 服务端取消 / 雷达视图 | 关键工程避坑指南 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL (10-17+)** | `tokio-postgres` | `COPY (SELECT ...) TO STDOUT` | `COPY tbl (cols) FROM STDIN` (CSV / Binary) | `CancelToken` (`PQcancel`) / `pg_stat_activity` + `pg_stat_progress_copy` | 需处理 `0x00` 字节清洗；PG14+ 支持 `pg_stat_progress_copy`；WAL 延迟查 `pg_wal_lsn_diff` |
| **华为云 DWS / GaussDB / openGauss** | 基于 `tokio-postgres` 扩展（需支持 GaussDB 认证与兼容层） | `COPY (...) TO STDOUT` | `COPY ... FROM STDIN`（注意 GaussDB 对 `COPY` 选项和列存表批大小敏感） | `PQcancel` / `pg_stat_activity`（降级无 `progress_copy`） | **核心避坑**：部分 GaussDB/openGauss 版本默认使用 `sha256` (RFC5802 变体) 或 `sm3` 鉴权，需验证 `tokio-postgres` 认证握手或封装 GaussDB auth patch / `libpq` 可选后端；分布键探测采用 `getdistributekey` → `pgxc_class` → PK；WAL 延迟回退 `pg_xlog_location_diff`；列存表不支持部分 `autovacuum` 参数需容错跳过 |
| **MySQL / MariaDB / TiDB / OB-MySQL** | `mysql_async` (纯 Rust 异步) | Streaming Binary ResultSet (`query_stream`) | 优先 `LOAD DATA LOCAL INFILE`（内存流回调，零落盘！）；服务端禁用 `local_infile` 时自动降级为多值批量 `INSERT INTO ... VALUES (...),(...)`（严格控制 `max_allowed_packet`） | 另起连接执行 `KILL QUERY <conn_id>` / `information_schema.PROCESSLIST` | **核心避坑**：MySQL DDL 会隐式提交事务；TiDB/OB 需控制单事务行数/大小（如每 10,000 行提交或按分片大小切分）防 `txn-total-size-limit`；注意 `sql_mode` 与 `0000-00-00` 零日期清洗 |
| **Oracle / OB-Oracle** | `oracle` 或 `sibyl` Crate（包装 ODPI-C / OCI，放入 `spawn_blocking`） | Array Fetch (`prefetch_rows = 4096`) + `ROWID` 物理切分 | Array Bind Batch `INSERT /*+ APPEND_VALUES */`（每批 2000~5000 行）；关闭约束与索引后吞吐极高 | `conn.break_execution()` (`OCIBreak`) / `v$session` + `v$sql` | **核心避坑**：作为可选 Cargo Feature (`--features oracle`)，运行期动态加载 Instant Client；字符集统一设 `AL32UTF8`；严格区分 `DATE`(含时分秒) 与 `TIMESTAMP`；空串 `''` 与 `NULL` 语义处理 |
| **达梦 DM8 / 人大金仓 KingbaseES** | Kingbase 可复用 PG 协议方言；DM8 可走 `odbc-api` 或 DM C DPI 封装 | 分片流式游标 / Array Fetch | ODBC Bulk Parameter Array Bind / Kingbase `COPY` | 会话取消视图 (`v$sessions` / `sys_stat_activity`) | 银行信创高频数据库；通过 `connector-odbc` + 方言元数据 SQL 插件即可快速支持，无需重写数据管道 |
| **SQL Server** | `tiberius` (纯 Rust 异步 TDS) | `Query::query` 流式行集 | 原生 TDS `bulk_insert` 协议（极速，零 SQL 拼接） | TDS Attention 包取消 / `sys.dm_exec_requests` | 无需安装 ODBC 驱动即可跨平台静态编译；注意 `NVARCHAR` UTF-16 与 UTF-8 转换 |
| **ClickHouse** | `clickhouse` / HTTP Native/RowBinary 流 | `SELECT ... FORMAT RowBinary` / `TabSeparated` | `INSERT INTO ... FORMAT RowBinary`（按 50万~100万行大批次提交！） | `KILL QUERY WHERE query_id = ...` / `system.processes` | **核心避坑**：ClickHouse 严禁小批次高频 `INSERT`（会触发 `Too many parts`），写入器必须在分片内聚合大块或按 Part 阈值刷盘；不支持事务回滚，故障恢复需依赖幂等分区替换 (`ALTER TABLE ... REPLACE PARTITION`) |
| **Local File 归档** | `std::fs` / `tokio::fs` + `flate2` / `zstd` / `parquet` | 流式解压读取 + `manifest.json` 校验 | `.part` 临时文件 + 原子 `rename` + `manifest.json` | 直接中断 IO + 删除 `.part` | 彻底统一 v5.0 的 `LOCAL_BACKUP` 与 `LOCAL_RESTORE`：备份即 `SourceDB -> LocalFile`，还原即 `LocalFile -> TargetDB`，甚至支持 `LocalFile(CSV) -> LocalFile(Parquet)` |

---

### 3.6 面向银行业工具箱的插件化业务模块扩展槽

呼应现有仓库 `agy_banking_toolbox_starter/docs/ARCHITECTURE_BLUEPRINT.md` 的蓝图，Rust 底座建成后，可将银行业高频数据开发能力作为标准工作台模块直接挂载在统一 `migrator-spi` + `migrator-server` 之上：

1. **模块 1 (`sync_backup`) — 异构高速迁移、脱敏下发与归档**：本文档核心主体，支持源端下推/管道内流式脱敏（姓名、证件号、卡号、手机号、金额扰动）。
2. **模块 2 (`schema_ddl`) — 跨库表结构比对 (Schema Diff) 与异构 DDL 转换器**：直接复用 `MetadataInspector` + `CanonicalType` IR + `SqlDialect::generate_create_table_ddl`，一键对比任意两库同表结构差异并生成安全的 `ALTER TABLE` 或异构建表脚本。
3. **模块 3 (`data_recon`) — 跨库数据一致性轧差核对**：迁移完成后自动或手动触发，并发查询源表与目标表的 `COUNT(1)`、所选金融数值列 `SUM/MIN/MAX`、按分组/日期维度的抽样 Hash 轧差，生成可导出 CSV 报告并记入 `audit_logs`。
4. **模块 4 (`server_radar`) — 跨库会话雷达与存储诊断**：除实时活跃 SQL 与一键 Cancel/Kill 外，为 DWS 提供 `table_skewness` 倾斜率扫描与表膨胀检查，为 PG/MySQL/Oracle 提供锁等待树与慢查询诊断。

---

## 第四部分：Web 前端与 API 演进契约（兼容并扩展异构能力）

重构后端为 Rust 后，前端继续坚持 **零构建（Zero-Build）、零外部 CDN、零 `innerHTML`、原生 HTML5 + CSS Grid + ES6 Module** 路线，但需做以下精准升级以适配异构数据库与生产合规：

1. **连接管理增强**：
   - 新增 `db_kind` 动态下拉（从 `GET /api/dialects` 动态拉取后端已编译启用的数据库方言、默认端口、支持的能力位图与扩展表单字段，如 Oracle Service Name、MySQL Charset、SSL Mode）；
   - 新增 `env_tag`（`PROD` 红色警示徽章 / `UAT` 琥珀色 / `DEV` 蓝灰色）与 `readonly_lock`（只读锁图标）；当选中 `PROD` 连接作为目标端时，前端高亮警示且按钮二次确认，后端硬拦截未授权写入。
2. **字段映射工作台增强**：
   - 增加“类型转换诊断状态”彩色标签（`无损` 绿 / `精度调整` 琥珀 / `需人工确认` 红）；
   - 增加可选“脱敏/转换算子”列（无 / 手机号掩码 / 身份证掩码 / 卡号掩码 / SHA-256 哈希 / 自定义 SQL 表达式）；
   - “预览 DDL”支持下拉预览目标方言特有配置（如 DWS 分布键与行列存选项、MySQL 字符集、ClickHouse 排序键）。
3. **分片与性能调优动态自适应**：
   - 根据源/目标连接的 `DialectCapabilities` 自动显隐或禁用不支持的选项（例如目标为 MySQL 时自动隐藏“尝试开启 UNLOGGED 模式”和“暂停 Autovacuum”，改为展示 MySQL 专属“批量提交行数 / 禁用唯一与外键检查 `unique_checks=0`”）。
   - 分片模式新增「原生分区切分」与「物理块切分（Oracle ROWID / PG ctid）」选项卡（仅当源方言支持时激活）。
4. **实时遥测升级（SSE + 轮询平滑兼容）**：
   - 保留 `GET /api/telemetry` 与全套既有 REST 契约，新增 `GET /api/events`（Server-Sent Events），实现 0 延迟日志推送与分片状态更新，同时保留轮询回退适配银行内网特殊代理环境。
5. **CLI 无人值守跑批模式（Rust 新增高价值能力）**：
   - 同一二进制支持：
     - `migrator serve [--port 0] [--browser] [--no-open]`（启动 Web 工作台，默认子命令）
     - `migrator run --job ./sync_orders.toml [--resume | --force-new]`（无缝接入银行 DolphinScheduler / Airflow / Control-M 定时调度体系）
     - `migrator diff --src conn_a:sch.tbl --tgt conn_b:sch.tbl`（CLI 结构比对与 DDL 导出）
     - `migrator recon --src conn_a:sch.tbl --tgt conn_b:sch.tbl --sum-cols amt,bal`（CLI 数据轧差核对）

---

## 第五部分：面向 Antigravity 的分阶段实施路线图与验收标准

> **给 Antigravity 的执行指引**：请严格按以下 Phase 顺序推进，**每个 Phase 必须编译通过、单元测试通过、集成验收闭环后再进入下一个 Phase**，严禁一次性生成大量未经编译验证的占位代码。

### Phase 0：Workspace 骨架、领域模型与安全存储底座
- **范围**：初始化 Cargo Workspace；完成 `migrator-model`、`migrator-spi`（核心 Trait 定义）、`migrator-store`（SQLite WAL + `XChaCha20-Poly1305` 凭据保险箱 + `saved_connections` 含 `env_tag`/`readonly_lock` + `migration_jobs`/`migration_shards` + `index_backups` + `audit_logs` + 防碰撞 SHA-256 作业签名）。
- **验收标准**：
  - `cargo test -p migrator-store` 100% 通过：覆盖凭据加解密、无明文回落、连接 CRUD、断点续传 `RUNNING->FAILED` 恢复、索引备份 Merge-Union、`audit_logs` 写入；
  - 验证 `SecretString` 序列化与 `Debug` 输出绝不包含明文密码。

### Phase 1：类型系统 IR + PostgreSQL / DWS 连接器 + 四层通道（Tier 1 & Tier 2）
- **范围**：实现 `migrator-type-system`（`CanonicalType` + PG/DWS 映射与 DDL 生成）、`connector-postgres`、`connector-dws`（含 `getdistributekey` → `pgxc_class` 回退、隐藏列过滤、WAL 延迟降级、Radar 降级）、`connector-local-file`（CSV / Gzip / Zstd + `manifest.json` + `.part` 原子落盘）、`migrator-sharding`（4 种基础分片 + 数值转哈希容错降级）、`migrator-pipeline`（Tier 1 同实例直传 + Tier 2 零解析 `Bytes` 有界通道 + 精确 CSV 行计数）。
- **验收标准**：
  - 达到与 Python v5.0 **100% 功能对等**；
  - 集成测试验证 DWS/PG 双端测试、表浏览、字段映射、自动建表、`APPEND`/`TRUNCATE`/`DROP_CREATE`（且验证续传时跳过高危前置动作）、索引备份卸载重建、Safe Stop 与 Force Abort (`PQcancel` 秒级回滚并重置 `PENDING`)。

### Phase 2：编排器、Axum 安全 BFF 与 Web 工作台闭环
- **范围**：实现 `migrator-orchestrator`（`Semaphore` 并发控制、双级 `CancellationToken`、3 秒节流 WAL 限流、原子遥测快照、环形日志缓冲）与 `migrator-server`（Axum 严格绑定 `127.0.0.1`、HttpOnly Session + HMAC-SHA256 CSRF + CSP + 限流 + `rust-embed` 内嵌 `web/` + 全部 REST 接口 + `/api/events` SSE + `/api/dialects`）；升级 `web/` 支持 `env_tag`、只读锁、`db_kind` 动态渲染与审计日志查看；完成 `migrator-app` 单文件构建。
- **验收标准**：
  - `cargo build --release` 产出单一独立二进制，断网环境下双击即可启动完整 Web 工作台；
  - 安全单测覆盖：无 CSRF 返回 403、路径穿越 `../` 返回 400/404、`PROD` 只读锁连接硬拦截写操作、响应头包含完整 CSP。

### Phase 3：异构数据通道 (Tier 3 `CanonicalBatch`) 与多数据库扩展首批（MySQL / TiDB / SQL Server）
- **范围**：在 `migrator-pipeline` 中实现列式 `CanonicalBatch` 通道、有界字节背压、字符集/NUL字节清洗算子、流式脱敏算子；实现 `connector-mysql`（MySQL/MariaDB/TiDB/OB-MySQL，含 `CRC32` 分片、`LOAD DATA LOCAL INFILE` 与批量 `INSERT` 自动降级、`KILL QUERY`、`PROCESSLIST`）与 `connector-mssql`（纯 Rust `tiberius` + TDS BulkLoad）。
- **验收标准**：
  - Docker Compose 集成测试跑通 4 组跨库矩阵：`MySQL -> PG`、`PG -> MySQL`、`MSSQL -> PG`、`MySQL -> LocalFile(Parquet/Zstd) -> PG`；
  - 覆盖特殊边界测试：含 `\n` 的多行文本字段、含 `\0` NUL 字节字符串、中文 UTF-8/GBK、`DECIMAL(28,8)` 金融金额零精度丢失、NULL 与空串、Emoji 4 字节字符。

### Phase 4：企业级与信创异构扩展（Oracle / DM8 / ClickHouse / ODBC）+ 高阶分片
- **范围**：通过可选 Cargo Feature 实现 `connector-oracle`（OCI Array Fetch / Array Bind / `ORA_HASH` / `ROWID` 物理块切分 / `OCIBreak` / `v$session`）、`connector-clickhouse`（RowBinary 大批写入 / `cityHash64`）、`connector-odbc`（达梦 DM8 / DB2 通用适配）；实现原生分区表分片 (`PartitionSplit`)。
- **验收标准**：
  - Feature 矩阵编译通过（默认轻量构建无需安装 Oracle OCI 或 unixODBC，开启 `--features oracle,odbc` 可完整编译）；
  - Oracle `DATE` 保留时分秒、无精度 `NUMBER` 诊断告警、大表 `ROWID` 切分无重复无遗漏。

### Phase 5：银行业高阶工作台模块与 CLI 生产化
- **范围**：集成 `schema_ddl`（跨库结构比对与异构 `ALTER`/建表生成）、`data_recon`（迁移后自动/手动 `COUNT`/`SUM`/`MIN`/`MAX` 轧差核对与 CSV 报告导出）、`migrator run --job *.toml` 无人值守 CLI 调度模式。
- **验收标准**：
  - 迁移完成后可一键完成全表或按日期分区轧差核对并生成审计留痕；
  - CLI 模式退出码规范（`0`=全部成功，`2`=部分分片失败可续传，`3`=用户中断，`1`=配置/安全拦截错误）。

---

## 附录 A：v5.0 精确工程契约速查表（确保单文档自包含，无需回翻 Python 源码）

### A.1 遥测进度与速率精确公式（源自 `core/orchestrator.py:219-277`）
- `live_rows = committed_rows + sum(active_shard.rows)`
- `live_bytes = committed_bytes + sum(active_shard.bytes)`
- `elapsed_sec = max(0.001, now - start_wall)`
- `shard_pct = (completed_shards / max(1, total_shards)) * 100.0`
- **平滑总进度 `overall_pct`**（解决单分片全表同步进度条长期停在 0% 的痛点）：
  - 若 `total_shards > 0 && completed_shards >= total_shards` → `100.0`
  - 否则若 `est_total_rows > 0`：
    - `row_pct = min(99.5, (live_rows / max(1, est_total_rows)) * 100.0)`
    - 若 `total_shards == 1` → `row_pct`，否则 → `max(shard_pct, row_pct)`
  - 否则 → `shard_pct`
- **增量同步机制**：
  - 日志环形缓冲区容量 `1500` 条，单调递增 `log_seq`；客户端通过 `?since_log={seq}` 仅拉取增量。
  - 分片表变更计数器 `shards_version` 仅在分片状态变更或作业结束时递增；客户端携带 `?shards_version={v}`，版本号一致时后端省略 `shards[]` 列表以节省序列化开销。

### A.2 PostgreSQL / DWS 关键元数据与调优 SQL 基线（源自 `core/db_engine.py`）
1. **快速列举用户表**（仅普通表 `r` 与分区主表 `p`，绝不 `COUNT(*)`）：
   ```sql
   SELECT c.relname AS table_name,
          GREATEST(c.reltuples::bigint, 0) AS est_rows,
          pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size,
          (SELECT COUNT(*) FROM pg_index i WHERE i.indrelid = c.oid) AS index_count
   FROM pg_class c
   JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
   ORDER BY c.reltuples DESC, c.relname ASC;
   ```
2. **精确提取用户列**（配合过滤 `SYSTEM_HIDDEN_COLUMNS` 与 `........pg.dropped*`）：
   ```sql
   SELECT a.attname AS column_name,
          pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
          a.attnotnull AS not_null,
          pg_get_expr(d.adbin, d.adrelid) AS column_default
   FROM pg_attribute a
   JOIN pg_class c ON c.oid = a.attrelid
   JOIN pg_namespace n ON n.oid = c.relnamespace
   LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
   WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped
   ORDER BY a.attnum ASC;
   ```
3. **DWS 分布键探测三级回退**：
   - 优先：`SELECT pg_catalog.getdistributekey(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2 LIMIT 1;`（复合分布键取首列）
   - 回退 1（DWS/GaussDB 系统表）：查 `pgxc_class`（`pclocatortype = 'H'` + `pcattnum` 关联 `pg_attribute`）
   - 回退 2：主键首列（`pg_index.indisprimary`）→ 表第 1 用户列
4. **写入侧加速与容错 SQL**：
   - 分片写入会话：`SET synchronous_commit = off;`（不支持则 rollback 后忽略）
   - 暂停/恢复 Autovacuum：`ALTER TABLE {tbl} SET (autovacuum_enabled = false, toast.autovacuum_enabled = false);`
   - 尝试 UNLOGGED：`ALTER TABLE {tbl} SET UNLOGGED;`（捕获含 `unlogged table does not support primary_replica mode` 时自动安全降级并记录告警）
   - 重建索引会话（`autocommit = true`）：`SET maintenance_work_mem = '2GB';` + `SET max_parallel_maintenance_workers = 4;` + 依次执行约束 DDL → 索引 DDL → 恢复 Autovacuum → `ANALYZE {tbl};`

### A.3 归档与索引备份 JSON 契约（Rust 升级版 `manifest.json`）

```json
{
  "format_version": 2,
  "created_at": "2026-12-10T10:00:00+08:00",
  "source_dialect": "Dws",
  "source_schema": "public",
  "source_table": "acct_txn_detail",
  "file_format": "csv_zstd",
  "columns": [
    {
      "name": "txn_id",
      "raw_type": "character varying(64)",
      "canonical_type": { "Varchar": { "length": 64, "byte_semantics": false } },
      "not_null": true,
      "comment": "交易流水号"
    }
  ],
  "distribution_keys": ["txn_id"],
  "constraints": [
    { "name": "pk_acct_txn", "type": "PRIMARY_KEY", "drop_ddl": "...", "rebuild_ddl": "..." }
  ],
  "indexes": [
    { "name": "idx_acct_dt", "drop_ddl": "...", "rebuild_ddl": "..." }
  ],
  "shards": [
    { "shard_id": 1, "file": "public_acct_txn_detail_shard_00001.csv.zst", "rows": 1250000, "sha256": "..." }
  ]
}
```

> 兼容要求：`LocalFileConnector` 读取旧版 v5.0 备份目录（无 `manifest.json`，仅有 `table_metadata_*.json` + `*.csv[.gz]`）时，应自动兼容解析旧格式，确保历史备份文件 100% 可还原。

---

## 附录 B：新 Rust 仓库首次启动提示词模板（可直接复制给 Antigravity）

```markdown
请先完整阅读架构文档 `docs/SYSTEM_ANALYSIS_AND_RUST_HETEROGENEOUS_BLUEPRINT.md`。

我们将严格按照该文档的“架构不变量”、“Cargo Workspace 分层设计”、“SPI Trait 体系”和“分阶段路线图”，使用 Rust 重构原 Python `dws_pg_migrator_v5` 系统，并从底层架构起支持异构数据库扩展（PG / DWS / MySQL / Oracle / MSSQL / ClickHouse / DM8 / LocalFile）。

核心约束提醒：
1. 严格修复原 Python 版的全部 12 项审计缺陷（包括：纯 Rust AEAD 凭据加密绝不降级 Base64、PROD 只读保护锁内核拦截、audit_logs 审计留痕、连接指纹纳入断点签名、统一 Dialect 标识符转义、精确 CSV 行计数）。
2. 同构 DWS ⇄ PG 必须保留 Tier 1（同实例直传）与 Tier 2（零解析 COPY 字节管道）极限性能，异构同步走 Tier 3（CanonicalBatch 列式有界通道）。
3. 最终编译为单文件独立二进制（rust-embed 内嵌零构建 web/ 前端，bundled SQLite），100% 适配银行无外网环境。

现在请先启动 **Phase 0**（初始化 Cargo Workspace、完成 `migrator-model`、`migrator-spi`、`migrator-store` 及完整单元测试）。请先输出 Phase 0 的文件清单与关键类型设计，确认后开始编码。
```
