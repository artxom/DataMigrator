//! Embedded SQLite3 Heterogeneous Connector (enables local SQLite <-> PG/DWS/MySQL migrations
//! AND instant zero-Docker heterogeneous integration/smoke testing!).

use async_trait::async_trait;
use chrono::Local;
use migrator_model::{
    BatchColumnSpec, BatchSchema, CanonicalBatch, CellValue, ColumnMetadata, ConstraintMetadata,
    DbKind, IndexBackupPayload, IndexMetadata, MigratorError, MigratorResult,
    ResolvedConnectionConfig, ServerCapacity, TableSchemaIR, TableSummary, TargetPreAction,
};
use migrator_spi::{
    ConnectionTestResult, DatabaseConnector, DialectCapabilities, LogCallback, MetadataInspector,
    ShardBatchReader, ShardBatchWriter, SqlDialect, TargetLifecycleHooks, TargetTableDdlSpec,
    TransferMetrics,
};
use migrator_type_system::{parse_source_type, GenericSqlDialect};
use rusqlite::types::Value as SqliteValue;
use rusqlite::{params_from_iter, Connection};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct SqliteConnector {
    dialect: GenericSqlDialect,
}

impl Default for SqliteConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl SqliteConnector {
    pub fn new() -> Self {
        Self {
            dialect: GenericSqlDialect::new(DbKind::Sqlite),
        }
    }

    fn open_conn(cfg: &ResolvedConnectionConfig) -> MigratorResult<Connection> {
        let path = cfg.dbname.trim();
        if path.is_empty() {
            return Err(MigratorError::Validation(
                "SQLite 数据库文件路径 (dbname) 不能为空".into(),
            ));
        }
        let conn = Connection::open(path)
            .map_err(|e| MigratorError::Database(format!("无法打开 SQLite 文件 `{path}`: {e}")))?;
        let _ = conn.busy_timeout(std::time::Duration::from_secs(30));
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");
        Ok(conn)
    }
}

struct SqliteBatchReader {
    schema: Arc<BatchSchema>,
    rx: mpsc::Receiver<MigratorResult<CanonicalBatch>>,
}

#[async_trait]
impl ShardBatchReader for SqliteBatchReader {
    fn schema(&self) -> Arc<BatchSchema> {
        Arc::clone(&self.schema)
    }

    async fn next_batch(&mut self) -> MigratorResult<Option<CanonicalBatch>> {
        match self.rx.recv().await {
            Some(Ok(b)) => Ok(Some(b)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

    async fn close(self: Box<Self>) -> MigratorResult<()> {
        Ok(())
    }
}

enum WriterCmd {
    Batch(CanonicalBatch),
    Commit,
    Rollback,
}

struct SqliteBatchWriter {
    tx: mpsc::Sender<WriterCmd>,
    done_rx: tokio::sync::oneshot::Receiver<MigratorResult<TransferMetrics>>,
}

#[async_trait]
impl ShardBatchWriter for SqliteBatchWriter {
    async fn write_batch(&mut self, batch: CanonicalBatch) -> MigratorResult<TransferMetrics> {
        let rows = batch.row_count as u64;
        let bytes = batch.estimated_bytes as u64;
        self.tx
            .send(WriterCmd::Batch(batch))
            .await
            .map_err(|_| MigratorError::Database("SQLite 写入后台线程已提前退出".into()))?;
        Ok(TransferMetrics { rows, bytes })
    }

    async fn commit(self: Box<Self>) -> MigratorResult<TransferMetrics> {
        let _ = self.tx.send(WriterCmd::Commit).await;
        drop(self.tx);
        self.done_rx
            .await
            .map_err(|_| MigratorError::Database("SQLite 提交结果接收失败".into()))?
    }

    async fn rollback(self: Box<Self>) -> MigratorResult<()> {
        let _ = self.tx.send(WriterCmd::Rollback).await;
        drop(self.tx);
        let _ = self.done_rx.await;
        Ok(())
    }
}

#[async_trait]
impl MetadataInspector for SqliteConnector {
    async fn list_schemas(&self, _cfg: &ResolvedConnectionConfig) -> MigratorResult<Vec<String>> {
        Ok(vec!["main".to_string()])
    }

    async fn list_tables_fast(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
    ) -> MigratorResult<Vec<TableSummary>> {
        let cfg = cfg.clone();
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let mut stmt = conn
                .prepare(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name ASC;",
                )
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            let names: Vec<String> = stmt
                .query_map([], |r| r.get(0))
                .map_err(|e| MigratorError::Database(e.to_string()))?
                .filter_map(Result::ok)
                .collect();

            let mut out = Vec::with_capacity(names.len());
            for tname in names {
                let idx_cnt: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND tbl_name=?1;",
                        [&tname],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                // SQLite does not have reltuples; query sqlite_stat1 if present, else 0 (fast O(1))
                let est_rows: i64 = conn
                    .query_row(
                        "SELECT CAST(stat AS INTEGER) FROM sqlite_stat1 WHERE tbl=?1 LIMIT 1;",
                        [&tname],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                out.push(TableSummary {
                    table_name: tname,
                    est_rows: est_rows.max(0) as u64,
                    total_size: "-".to_string(),
                    index_count: idx_cnt.max(0) as u64,
                });
            }
            Ok(out)
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn table_exists(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
    ) -> MigratorResult<bool> {
        let cfg = cfg.clone();
        let tbl = table.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let exists: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1;",
                    [&tbl],
                    |r| r.get(0),
                )
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            Ok(exists > 0)
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn get_table_estimated_rows(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
    ) -> MigratorResult<u64> {
        let cfg = cfg.clone();
        let tbl = table.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let est: i64 = conn
                .query_row(
                    "SELECT CAST(stat AS INTEGER) FROM sqlite_stat1 WHERE tbl=?1 LIMIT 1;",
                    [&tbl],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            Ok(est.max(0) as u64)
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn inspect_table_schema(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<TableSchemaIR> {
        let cfg = cfg.clone();
        let sch = schema.to_string();
        let tbl = table.to_string();
        let dialect = self.dialect;

        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let pragma_sql = format!("PRAGMA table_info({});", dialect.quote_ident(&tbl));
            let mut stmt = conn
                .prepare(&pragma_sql)
                .map_err(|e| MigratorError::Database(e.to_string()))?;

            let mut columns = Vec::new();
            let mut pk_col = String::new();
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, i64>(5)?,
                    ))
                })
                .map_err(|e| MigratorError::Database(e.to_string()))?;

            for item in rows {
                let (name, dtype, notnull, dflt, pk) =
                    item.map_err(|e| MigratorError::Database(e.to_string()))?;
                if pk == 1 && pk_col.is_empty() {
                    pk_col = name.clone();
                }
                let effective_type = if dtype.trim().is_empty() {
                    "TEXT".to_string()
                } else {
                    dtype
                };
                let ct = parse_source_type(DbKind::Sqlite, &effective_type);
                columns.push(ColumnMetadata {
                    column_name: name,
                    data_type: effective_type,
                    canonical_type: Some(ct),
                    not_null: notnull != 0,
                    column_default: dflt,
                    comment: None,
                });
            }

            let mut indexes = Vec::new();
            let mut idx_stmt = conn
                .prepare("SELECT name, sql FROM sqlite_master WHERE type='index' AND tbl_name=?1 AND sql IS NOT NULL;")
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            let idx_rows = idx_stmt
                .query_map([&tbl], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            for item in idx_rows {
                let (iname, isql) = item.map_err(|e| MigratorError::Database(e.to_string()))?;
                let rebuild = format!("{};", isql.trim_end_matches(';'));
                let drop_ddl = format!("DROP INDEX IF EXISTS {};", dialect.quote_ident(&iname));
                indexes.push(IndexMetadata {
                    name: iname,
                    indexdef: rebuild.clone(),
                    drop_ddl,
                    rebuild_ddl: rebuild,
                });
            }

            let best_col = if !pk_col.is_empty() {
                pk_col.clone()
            } else {
                columns
                    .first()
                    .map(|c| c.column_name.clone())
                    .unwrap_or_else(|| "rowid".to_string())
            };
            let best_mode = columns
                .iter()
                .find(|c| c.column_name.eq_ignore_ascii_case(&best_col))
                .map(|c| {
                    let dl = c.data_type.to_lowercase();
                    if dl.contains("int") || dl.contains("num") || dl.contains("dec") {
                        "NUMERIC"
                    } else {
                        "HASH_MOD"
                    }
                })
                .unwrap_or("HASH_MOD")
                .to_string();

            Ok(TableSchemaIR {
                dialect: DbKind::Sqlite,
                schema: sch,
                table: tbl,
                columns,
                dist_key: String::new(),
                pk_col,
                recommended_col: best_col,
                recommended_mode: best_mode,
                constraints: Vec::<ConstraintMetadata>::new(),
                indexes,
            })
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn query_numeric_bounds(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
        column: &str,
    ) -> MigratorResult<Option<(i128, i128)>> {
        let cfg = cfg.clone();
        let q_tbl = self.dialect.quote_ident(table);
        let q_col = self.dialect.quote_ident(column);
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let sql = format!("SELECT MIN({q_col}), MAX({q_col}) FROM {q_tbl};");
            let (min_v, max_v): (Option<i64>, Option<i64>) = conn
                .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            Ok(match (min_v, max_v) {
                (Some(a), Some(b)) => Some((i128::from(a), i128::from(b))),
                _ => None,
            })
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn query_reconciliation_stats(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
        where_filter: &str,
        sum_columns: &[String],
    ) -> MigratorResult<HashMap<String, String>> {
        let cfg = cfg.clone();
        let q_tbl = self.dialect.quote_ident(table);
        let wf = if where_filter.trim().is_empty() {
            "1=1".to_string()
        } else {
            where_filter.trim().to_string()
        };
        let cols: Vec<(String, String)> = sum_columns
            .iter()
            .map(|c| (c.clone(), self.dialect.quote_ident(c)))
            .collect();

        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let mut stats = HashMap::new();
            let cnt: i64 = conn
                .query_row(
                    &format!("SELECT COUNT(1) FROM {q_tbl} WHERE {wf};"),
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            stats.insert("ROW_COUNT".to_string(), cnt.to_string());

            for (raw_col, q_col) in cols {
                let sum_str: String = conn
                    .query_row(
                        &format!(
                            "SELECT COALESCE(CAST(SUM(CAST({q_col} AS REAL)) AS TEXT), '0') FROM {q_tbl} WHERE {wf};"
                        ),
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or_else(|_| "0".to_string());
                stats.insert(format!("SUM({raw_col})"), sum_str);
            }
            Ok(stats)
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }
}

#[async_trait]
impl TargetLifecycleHooks for SqliteConnector {
    async fn ensure_schema_and_create_table(
        &self,
        cfg: &ResolvedConnectionConfig,
        spec: &TargetTableDdlSpec,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let cfg = cfg.clone();
        let stmts = self.dialect.generate_create_table_ddl(spec);
        let tbl = spec.table.clone();
        let log_clone = Arc::clone(log);

        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            for s in &stmts {
                conn.execute_batch(s)
                    .map_err(|e| MigratorError::Database(format!("SQLite 建表失败: {e}")))?;
            }
            log_clone(&format!(
                "[DDL自动建表] SQLite 目标表 {tbl} 创建/确认成功。"
            ));
            Ok(())
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn execute_pre_action(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
        action: TargetPreAction,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let cfg = cfg.clone();
        let q_tbl = self.dialect.quote_ident(table);
        let tbl = table.to_string();
        let log_clone = Arc::clone(log);

        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            match action {
                TargetPreAction::Append => {}
                TargetPreAction::Truncate => {
                    log_clone(&format!("[目标表前置策略] 正在清空 SQLite 表 {tbl}..."));
                    conn.execute(&format!("DELETE FROM {q_tbl};"), [])
                        .map_err(|e| MigratorError::Database(e.to_string()))?;
                }
                TargetPreAction::DropCreate => {
                    log_clone(&format!("[目标表前置策略] 正在删除 SQLite 表 {tbl}..."));
                    conn.execute(&format!("DROP TABLE IF EXISTS {q_tbl};"), [])
                        .map_err(|e| MigratorError::Database(e.to_string()))?;
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn fetch_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<IndexBackupPayload> {
        let ir = self.inspect_table_schema(cfg, schema, table).await?;
        Ok(IndexBackupPayload {
            schema: schema.to_string(),
            table: table.to_string(),
            backed_up_at: Local::now().format("%Y-%m-%dT%H:%M:%S").to_string(),
            constraints: ir.constraints,
            indexes: ir.indexes,
        })
    }

    async fn drop_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let cfg = cfg.clone();
        let indexes = payload.indexes.clone();
        let log_clone = Arc::clone(log);
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            for idx in indexes {
                log_clone(&format!("[卸载索引] 执行: {}", idx.drop_ddl));
                let _ = conn.execute(&idx.drop_ddl, []);
            }
            Ok(())
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn rebuild_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        run_analyze: bool,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let cfg = cfg.clone();
        let indexes = payload.indexes.clone();
        let q_tbl = self.dialect.quote_ident(&payload.table);
        let log_clone = Arc::clone(log);
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            for idx in indexes {
                log_clone(&format!("[重建索引] 执行: {}", idx.rebuild_ddl));
                let _ = conn.execute(&idx.rebuild_ddl, []);
            }
            if run_analyze {
                let _ = conn.execute(&format!("ANALYZE {q_tbl};"), []);
                log_clone(&format!("[统计信息] SQLite ANALYZE {q_tbl} 完成。"));
            }
            Ok(())
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }
}

#[async_trait]
impl DatabaseConnector for SqliteConnector {
    fn db_kind(&self) -> DbKind {
        DbKind::Sqlite
    }

    fn capabilities(&self) -> DialectCapabilities {
        DialectCapabilities {
            db_kind: DbKind::Sqlite,
            display_name: "SQLite 3 (Embedded)".to_string(),
            default_port: 0,
            runtime_enabled: true,
            supports_schemas: false,
            supports_native_copy_wire: false,
            wire_family: None,
            supports_server_side_insert_select: false,
            supports_transactional_ddl: true,
            supports_unlogged_table: false,
            supports_autovacuum_toggle: false,
            supports_distribution_key: false,
            supports_partition_sharding: false,
            supports_replication_lag_probe: false,
            supports_session_radar: false,
            supports_out_of_band_cancel: false,
            supports_index_lifecycle: true,
        }
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }

    fn inspector(&self) -> &dyn MetadataInspector {
        self
    }

    async fn test_connection(
        &self,
        cfg: &ResolvedConnectionConfig,
    ) -> MigratorResult<ConnectionTestResult> {
        let cfg = cfg.clone();
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_conn(&cfg)?;
            let ver: String = conn
                .query_row("SELECT 'SQLite ' || sqlite_version();", [], |r| r.get(0))
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            Ok(ConnectionTestResult {
                version: ver,
                detected_type: DbKind::Sqlite,
            })
        })
        .await
        .map_err(|e| MigratorError::Internal(e.to_string()))?
    }

    async fn probe_capacity(
        &self,
        cfg: &ResolvedConnectionConfig,
    ) -> MigratorResult<ServerCapacity> {
        let res = self.test_connection(cfg).await?;
        Ok(ServerCapacity {
            engine: DbKind::Sqlite,
            version_short: res.version,
            max_connections: 8,
            active_connections: 1,
            free_connections: 7,
            shared_buffers: "WAL".into(),
            maintenance_work_mem: "Local RAM".into(),
            max_worker_processes: 2,
            dws_dn_count: 0,
        })
    }

    async fn open_batch_reader(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
        columns: &[ColumnMetadata],
        where_clause: &str,
        batch_size: usize,
        cancel_token: CancellationToken,
    ) -> MigratorResult<Box<dyn ShardBatchReader>> {
        let schema = Arc::new(BatchSchema {
            columns: columns
                .iter()
                .map(|c| BatchColumnSpec {
                    name: c.column_name.clone(),
                    canonical_type: c
                        .canonical_type
                        .clone()
                        .unwrap_or_else(|| parse_source_type(DbKind::Sqlite, &c.data_type)),
                })
                .collect(),
        });
        let q_cols: Vec<String> = columns
            .iter()
            .map(|c| self.dialect.quote_ident(&c.column_name))
            .collect();
        let sql = format!(
            "SELECT {} FROM {} WHERE {};",
            q_cols.join(", "),
            self.dialect.quote_ident(table),
            where_clause
        );
        let cfg = cfg.clone();
        let schema_clone = Arc::clone(&schema);
        let (tx, rx) = mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let run = (|| -> MigratorResult<()> {
                let conn = Self::open_conn(&cfg)?;
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| MigratorError::Database(e.to_string()))?;
                let col_count = schema_clone.columns.len();
                let mut rows = stmt
                    .query([])
                    .map_err(|e| MigratorError::Database(e.to_string()))?;
                let mut buf = Vec::with_capacity(batch_size.max(256));

                while let Some(row) = rows
                    .next()
                    .map_err(|e| MigratorError::Database(e.to_string()))?
                {
                    if cancel_token.is_cancelled() {
                        return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                    }
                    let mut out_row = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        let val = row
                            .get_ref(i)
                            .map_err(|e| MigratorError::Database(e.to_string()))?;
                        let cell = match val {
                            rusqlite::types::ValueRef::Null => CellValue::Null,
                            rusqlite::types::ValueRef::Integer(n) => CellValue::Int64(n),
                            rusqlite::types::ValueRef::Real(f) => CellValue::Float64(f),
                            rusqlite::types::ValueRef::Text(t) => {
                                CellValue::Text(String::from_utf8_lossy(t).into_owned())
                            }
                            rusqlite::types::ValueRef::Blob(b) => CellValue::Bytes(b.to_vec()),
                        };
                        out_row.push(cell);
                    }
                    buf.push(out_row);
                    if buf.len() >= batch_size.max(256) {
                        let batch = CanonicalBatch::from_rows(
                            Arc::clone(&schema_clone),
                            std::mem::take(&mut buf),
                        );
                        if tx.blocking_send(Ok(batch)).is_err() {
                            return Ok(());
                        }
                    }
                }
                if !buf.is_empty() {
                    let batch = CanonicalBatch::from_rows(schema_clone, buf);
                    let _ = tx.blocking_send(Ok(batch));
                }
                Ok(())
            })();
            if let Err(e) = run {
                let _ = tx.blocking_send(Err(e));
            }
        });

        Ok(Box::new(SqliteBatchReader { schema, rx }))
    }

    async fn open_batch_writer(
        &self,
        cfg: &ResolvedConnectionConfig,
        _schema: &str,
        table: &str,
        columns: &[ColumnMetadata],
        _cancel_token: CancellationToken,
    ) -> MigratorResult<Box<dyn ShardBatchWriter>> {
        let q_tbl = self.dialect.quote_ident(table);
        let q_cols: Vec<String> = columns
            .iter()
            .map(|c| self.dialect.quote_ident(&c.column_name))
            .collect();
        let placeholders = vec!["?"; columns.len()].join(", ");
        let insert_sql = format!(
            "INSERT INTO {q_tbl} ({}) VALUES ({placeholders});",
            q_cols.join(", ")
        );
        let cfg = cfg.clone();

        let (tx, mut rx) = mpsc::channel::<WriterCmd>(4);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();

        tokio::task::spawn_blocking(move || {
            let res = (|| -> MigratorResult<TransferMetrics> {
                let mut conn = Self::open_conn(&cfg)?;
                let tx_sql = conn
                    .transaction()
                    .map_err(|e| MigratorError::Database(e.to_string()))?;
                let mut total_rows = 0u64;
                let mut total_bytes = 0u64;
                let mut should_commit = false;

                {
                    let mut stmt = tx_sql
                        .prepare(&insert_sql)
                        .map_err(|e| MigratorError::Database(e.to_string()))?;
                    while let Some(cmd) = rx.blocking_recv() {
                        match cmd {
                            WriterCmd::Batch(batch) => {
                                total_rows += batch.row_count as u64;
                                total_bytes += batch.estimated_bytes as u64;
                                for row in batch.row_iter() {
                                    let vals: Vec<SqliteValue> =
                                        row.into_iter().map(cell_to_sqlite_val).collect();
                                    stmt.execute(params_from_iter(vals))
                                        .map_err(|e| MigratorError::Database(e.to_string()))?;
                                }
                            }
                            WriterCmd::Commit => {
                                should_commit = true;
                                break;
                            }
                            WriterCmd::Rollback => {
                                should_commit = false;
                                break;
                            }
                        }
                    }
                }

                if should_commit {
                    tx_sql
                        .commit()
                        .map_err(|e| MigratorError::Database(e.to_string()))?;
                } else {
                    let _ = tx_sql.rollback();
                }
                Ok(TransferMetrics {
                    rows: total_rows,
                    bytes: total_bytes,
                })
            })();
            let _ = done_tx.send(res);
        });

        Ok(Box::new(SqliteBatchWriter { tx, done_rx }))
    }

    fn lifecycle_hooks(&self) -> Option<&dyn TargetLifecycleHooks> {
        Some(self)
    }
}

fn cell_to_sqlite_val(cell: &CellValue) -> SqliteValue {
    match cell {
        CellValue::Null => SqliteValue::Null,
        CellValue::Bool(b) => SqliteValue::Integer(if *b { 1 } else { 0 }),
        CellValue::Int64(v) => SqliteValue::Integer(*v),
        CellValue::UInt64(v) => {
            if *v <= i64::MAX as u64 {
                SqliteValue::Integer(*v as i64)
            } else {
                SqliteValue::Text(v.to_string())
            }
        }
        CellValue::Float64(f) => SqliteValue::Real(*f),
        CellValue::Decimal(s)
        | CellValue::Text(s)
        | CellValue::Date(s)
        | CellValue::Time(s)
        | CellValue::Timestamp(s)
        | CellValue::Json(s)
        | CellValue::Uuid(s) => SqliteValue::Text(s.clone()),
        CellValue::Bytes(b) => SqliteValue::Blob(b.clone()),
    }
}
