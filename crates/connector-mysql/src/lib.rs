//! MySQL / MariaDB / TiDB / OceanBase-MySQL Connector built on pure-Rust async `mysql_async`.
//! Supports streaming batch reads, high-speed multi-row batched INSERT writes with atomic
//! transaction rollback, CRC32 sharding, `information_schema` metadata & index lifecycle,
//! and out-of-band `KILL QUERY` cancellation + `PROCESSLIST` server radar.

use async_trait::async_trait;
use chrono::Local;
use futures::StreamExt;
use migrator_model::{
    BatchColumnSpec, BatchSchema, CanonicalBatch, CanonicalType, CellValue, ColumnMetadata,
    ConstraintMetadata, DbKind, IndexBackupPayload, IndexMetadata, MigratorError, MigratorResult,
    ResolvedConnectionConfig, ServerCapacity, ServerSessionRow, TableSchemaIR, TableSummary,
    TargetPreAction,
};
use migrator_spi::{
    ConnectionTestResult, DatabaseConnector, DialectCapabilities, LogCallback, MetadataInspector,
    NativeCancelHandle, ServerSessionRadar, ShardBatchReader, ShardBatchWriter, SqlDialect,
    TargetLifecycleHooks, TargetTableDdlSpec, TransferMetrics,
};
use migrator_type_system::{parse_source_type, GenericSqlDialect};
use mysql_async::prelude::*;
use mysql_async::{Conn, OptsBuilder, Params, TxOpts, Value as MyValue};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct MysqlCancelHandle {
    cfg: ResolvedConnectionConfig,
    connection_id: u64,
}

#[async_trait]
impl NativeCancelHandle for MysqlCancelHandle {
    async fn cancel(&self) -> MigratorResult<()> {
        let mut conn = MysqlConnector::open_conn(&self.cfg).await?;
        let _ = conn
            .query_drop(format!("KILL QUERY {};", self.connection_id))
            .await;
        let _ = conn.disconnect().await;
        Ok(())
    }
}

pub struct MysqlConnector {
    kind: DbKind,
    dialect: GenericSqlDialect,
}

impl MysqlConnector {
    pub fn mysql() -> Self {
        Self {
            kind: DbKind::Mysql,
            dialect: GenericSqlDialect::new(DbKind::Mysql),
        }
    }

    pub fn mariadb() -> Self {
        Self {
            kind: DbKind::Mariadb,
            dialect: GenericSqlDialect::new(DbKind::Mariadb),
        }
    }

    pub fn tidb() -> Self {
        Self {
            kind: DbKind::Tidb,
            dialect: GenericSqlDialect::new(DbKind::Tidb),
        }
    }

    pub fn oceanbase_mysql() -> Self {
        Self {
            kind: DbKind::OceanbaseMysql,
            dialect: GenericSqlDialect::new(DbKind::OceanbaseMysql),
        }
    }

    async fn open_conn(cfg: &ResolvedConnectionConfig) -> MigratorResult<Conn> {
        let mut opts = OptsBuilder::default()
            .ip_or_hostname(cfg.host.trim())
            .tcp_port(cfg.port)
            .user(Some(cfg.user.trim()))
            .pass(Some(cfg.password_plaintext()));
        if !cfg.dbname.trim().is_empty() {
            opts = opts.db_name(Some(cfg.dbname.trim()));
        }
        Conn::new(opts)
            .await
            .map_err(|e| MigratorError::Database(format!("连接 MySQL 失败: {e}")))
    }

    fn effective_schema<'a>(cfg: &'a ResolvedConnectionConfig, schema: &'a str) -> &'a str {
        let s = schema.trim();
        if s.is_empty() || s.eq_ignore_ascii_case("public") {
            let db = cfg.dbname.trim();
            if !db.is_empty() {
                return db;
            }
        }
        s
    }
}

struct MysqlBatchReader {
    schema: Arc<BatchSchema>,
    cancel_handle: Arc<dyn NativeCancelHandle>,
    rx: mpsc::Receiver<MigratorResult<CanonicalBatch>>,
}

#[async_trait]
impl ShardBatchReader for MysqlBatchReader {
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>> {
        Some(Arc::clone(&self.cancel_handle))
    }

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

enum MyWriterMsg {
    Batch(CanonicalBatch),
    Commit,
    Rollback,
}

struct MysqlBatchWriter {
    cancel_handle: Arc<dyn NativeCancelHandle>,
    tx: mpsc::Sender<MyWriterMsg>,
    done_rx: tokio::sync::oneshot::Receiver<MigratorResult<TransferMetrics>>,
}

#[async_trait]
impl ShardBatchWriter for MysqlBatchWriter {
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>> {
        Some(Arc::clone(&self.cancel_handle))
    }

    async fn write_batch(&mut self, batch: CanonicalBatch) -> MigratorResult<TransferMetrics> {
        let rows = batch.row_count as u64;
        let bytes = batch.estimated_bytes as u64;
        self.tx
            .send(MyWriterMsg::Batch(batch))
            .await
            .map_err(|_| MigratorError::Database("MySQL 写入任务已提前关闭".into()))?;
        Ok(TransferMetrics { rows, bytes })
    }

    async fn commit(self: Box<Self>) -> MigratorResult<TransferMetrics> {
        let _ = self.tx.send(MyWriterMsg::Commit).await;
        drop(self.tx);
        self.done_rx
            .await
            .map_err(|_| MigratorError::Database("MySQL 提交状态接收失败".into()))?
    }

    async fn rollback(self: Box<Self>) -> MigratorResult<()> {
        let _ = self.tx.send(MyWriterMsg::Rollback).await;
        drop(self.tx);
        let _ = self.done_rx.await;
        Ok(())
    }
}

fn mysql_value_to_cell(val: MyValue, ct: &CanonicalType) -> CellValue {
    match val {
        MyValue::NULL => CellValue::Null,
        MyValue::Int(i) => {
            if matches!(ct, CanonicalType::Boolean) {
                CellValue::Bool(i != 0)
            } else {
                CellValue::Int64(i)
            }
        }
        MyValue::UInt(u) => {
            if matches!(ct, CanonicalType::Boolean) {
                CellValue::Bool(u != 0)
            } else {
                CellValue::UInt64(u)
            }
        }
        MyValue::Float(f) => CellValue::Float64(f64::from(f)),
        MyValue::Double(d) => CellValue::Float64(d),
        MyValue::Date(y, m, d, h, min, s, us) => {
            if matches!(ct, CanonicalType::Date) && h == 0 && min == 0 && s == 0 && us == 0 {
                CellValue::Date(format!("{y:04}-{m:02}-{d:02}"))
            } else if us > 0 {
                CellValue::Timestamp(format!(
                    "{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}.{us:06}"
                ))
            } else {
                CellValue::Timestamp(format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}"))
            }
        }
        MyValue::Time(neg, days, h, min, s, us) => {
            let total_h = days * 24 + u32::from(h);
            let sign = if neg { "-" } else { "" };
            if us > 0 {
                CellValue::Time(format!("{sign}{total_h:02}:{min:02}:{s:02}.{us:06}"))
            } else {
                CellValue::Time(format!("{sign}{total_h:02}:{min:02}:{s:02}"))
            }
        }
        MyValue::Bytes(bytes) => match ct {
            CanonicalType::Binary { .. }
            | CanonicalType::Varbinary { .. }
            | CanonicalType::Blob => CellValue::Bytes(bytes),
            CanonicalType::Decimal { .. } => {
                CellValue::Decimal(String::from_utf8_lossy(&bytes).into_owned())
            }
            CanonicalType::Json { .. } => {
                CellValue::Json(String::from_utf8_lossy(&bytes).into_owned())
            }
            CanonicalType::Boolean => {
                let s = String::from_utf8_lossy(&bytes);
                CellValue::Bool(s == "1" || s.eq_ignore_ascii_case("true") || bytes == [1])
            }
            CanonicalType::Date => CellValue::Date(String::from_utf8_lossy(&bytes).into_owned()),
            CanonicalType::Timestamp { .. } => {
                CellValue::Timestamp(String::from_utf8_lossy(&bytes).into_owned())
            }
            _ => CellValue::Text(String::from_utf8_lossy(&bytes).into_owned()),
        },
    }
}

fn cell_to_mysql_value(cell: &CellValue) -> MyValue {
    match cell {
        CellValue::Null => MyValue::NULL,
        CellValue::Bool(b) => MyValue::Int(if *b { 1 } else { 0 }),
        CellValue::Int64(v) => MyValue::Int(*v),
        CellValue::UInt64(v) => MyValue::UInt(*v),
        CellValue::Float64(f) => MyValue::Double(*f),
        CellValue::Decimal(s)
        | CellValue::Text(s)
        | CellValue::Date(s)
        | CellValue::Time(s)
        | CellValue::Json(s)
        | CellValue::Uuid(s) => MyValue::Bytes(s.as_bytes().to_vec()),
        CellValue::Timestamp(s) => {
            // Strip timezone suffix (e.g. `+00`, `+08:00`, `Z`) for MySQL DATETIME compatibility
            let cleaned = strip_tz_for_mysql(s);
            MyValue::Bytes(cleaned.into_bytes())
        }
        CellValue::Bytes(b) => MyValue::Bytes(b.clone()),
    }
}

fn strip_tz_for_mysql(s: &str) -> String {
    let trimmed = s.trim().replace('T', " ");
    let trimmed = trimmed.strip_suffix('Z').unwrap_or(&trimmed);
    // Find timezone offset `+` or `-` after the date portion (index >= 11)
    if trimmed.len() > 11 {
        if let Some(pos) = trimmed[11..].find(['+', '-']) {
            return trimmed[..11 + pos].trim().to_string();
        }
    }
    trimmed.to_string()
}

#[async_trait]
impl MetadataInspector for MysqlConnector {
    async fn list_schemas(&self, cfg: &ResolvedConnectionConfig) -> MigratorResult<Vec<String>> {
        let mut conn = Self::open_conn(cfg).await?;
        let rows: Vec<String> = conn
            .query(
                r#"
                SELECT SCHEMA_NAME
                FROM information_schema.SCHEMATA
                WHERE SCHEMA_NAME NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
                ORDER BY SCHEMA_NAME ASC;
                "#,
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = conn.disconnect().await;
        if rows.is_empty() && !cfg.dbname.is_empty() {
            Ok(vec![cfg.dbname.clone()])
        } else {
            Ok(rows)
        }
    }

    async fn list_tables_fast(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
    ) -> MigratorResult<Vec<TableSummary>> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let rows: Vec<(String, u64, u64, u64)> = conn
            .exec(
                r#"
                SELECT t.TABLE_NAME,
                       COALESCE(t.TABLE_ROWS, 0) AS est_rows,
                       COALESCE(t.DATA_LENGTH, 0) + COALESCE(t.INDEX_LENGTH, 0) AS total_bytes,
                       (SELECT COUNT(DISTINCT s.INDEX_NAME)
                        FROM information_schema.STATISTICS s
                        WHERE s.TABLE_SCHEMA = t.TABLE_SCHEMA AND s.TABLE_NAME = t.TABLE_NAME) AS idx_cnt
                FROM information_schema.TABLES t
                WHERE t.TABLE_SCHEMA = ? AND t.TABLE_TYPE = 'BASE TABLE'
                ORDER BY est_rows DESC, t.TABLE_NAME ASC;
                "#,
                (sch,),
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = conn.disconnect().await;

        Ok(rows
            .into_iter()
            .map(|(table_name, est_rows, bytes, index_count)| TableSummary {
                table_name,
                est_rows,
                total_size: format_pretty_bytes(bytes),
                index_count,
            })
            .collect())
    }

    async fn table_exists(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<bool> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let cnt: Option<u64> = conn
            .exec_first(
                "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE';",
                (sch, table),
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = conn.disconnect().await;
        Ok(cnt.unwrap_or(0) > 0)
    }

    async fn get_table_estimated_rows(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<u64> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let est: Option<u64> = conn
            .exec_first(
                "SELECT COALESCE(TABLE_ROWS, 0) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?;",
                (sch, table),
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = conn.disconnect().await;
        Ok(est.unwrap_or(0))
    }

    async fn inspect_table_schema(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<TableSchemaIR> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let col_rows: Vec<(String, String, String, Option<String>, String, Option<String>)> = conn
            .exec(
                r#"
                SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, COLUMN_KEY, COLUMN_COMMENT
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION ASC;
                "#,
                (sch, table),
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;

        let mut columns = Vec::with_capacity(col_rows.len());
        let mut pk_col = String::new();
        for (cname, ctype, is_null, dflt, ckey, comment) in col_rows {
            if ckey == "PRI" && pk_col.is_empty() {
                pk_col = cname.clone();
            }
            let ct = parse_source_type(self.kind, &ctype);
            columns.push(ColumnMetadata {
                column_name: cname,
                data_type: ctype,
                canonical_type: Some(ct),
                not_null: is_null.eq_ignore_ascii_case("NO"),
                column_default: dflt,
                comment: comment.filter(|s| !s.is_empty()),
            });
        }

        // Fetch secondary indexes
        let idx_rows: Vec<(String, i64, String, u32)> = conn
            .exec(
                r#"
                SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME <> 'PRIMARY'
                ORDER BY INDEX_NAME ASC, SEQ_IN_INDEX ASC;
                "#,
                (sch, table),
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = conn.disconnect().await;

        let mut grouped: BTreeMap<String, (bool, Vec<String>)> = BTreeMap::new();
        for (iname, non_unique, col, _seq) in idx_rows {
            let entry = grouped
                .entry(iname)
                .or_insert((non_unique == 0, Vec::new()));
            entry.1.push(self.dialect.quote_ident(&col));
        }

        let q_tbl = self.dialect.qualify_table(sch, table);
        let mut indexes = Vec::new();
        for (iname, (is_unique, cols)) in grouped {
            let q_idx = self.dialect.quote_ident(&iname);
            let uniq = if is_unique { "UNIQUE " } else { "" };
            let rebuild_ddl = format!(
                "CREATE {uniq}INDEX {q_idx} ON {q_tbl} ({});",
                cols.join(", ")
            );
            let drop_ddl = format!("ALTER TABLE {q_tbl} DROP INDEX {q_idx};");
            indexes.push(IndexMetadata {
                name: iname,
                indexdef: rebuild_ddl.clone(),
                drop_ddl,
                rebuild_ddl,
            });
        }

        let best_col = if !pk_col.is_empty() {
            pk_col.clone()
        } else {
            columns
                .first()
                .map(|c| c.column_name.clone())
                .unwrap_or_else(|| "id".to_string())
        };
        let best_mode = columns
            .iter()
            .find(|c| c.column_name.eq_ignore_ascii_case(&best_col))
            .map(|c| {
                let dt = c.data_type.to_lowercase();
                if dt.contains("int") || dt.contains("dec") || dt.contains("num") {
                    "NUMERIC"
                } else {
                    "HASH_MOD"
                }
            })
            .unwrap_or("HASH_MOD")
            .to_string();

        Ok(TableSchemaIR {
            dialect: self.kind,
            schema: sch.to_string(),
            table: table.to_string(),
            columns,
            dist_key: String::new(),
            pk_col,
            recommended_col: best_col,
            recommended_mode: best_mode,
            constraints: Vec::<ConstraintMetadata>::new(),
            indexes,
        })
    }

    async fn query_numeric_bounds(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        column: &str,
    ) -> MigratorResult<Option<(i128, i128)>> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let q_tbl = self.dialect.qualify_table(sch, table);
        let q_col = self.dialect.quote_ident(column);
        let row: Option<(Option<i64>, Option<i64>)> = conn
            .query_first(format!(
                "SELECT CAST(MIN({q_col}) AS SIGNED), CAST(MAX({q_col}) AS SIGNED) FROM {q_tbl};"
            ))
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = conn.disconnect().await;
        Ok(match row {
            Some((Some(a), Some(b))) => Some((i128::from(a), i128::from(b))),
            _ => None,
        })
    }

    async fn query_reconciliation_stats(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        where_filter: &str,
        sum_columns: &[String],
    ) -> MigratorResult<HashMap<String, String>> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let q_tbl = self.dialect.qualify_table(sch, table);
        let wf = if where_filter.trim().is_empty() {
            "1=1"
        } else {
            where_filter.trim()
        };

        let mut stats = HashMap::new();
        let cnt: Option<u64> = conn
            .query_first(format!("SELECT COUNT(1) FROM {q_tbl} WHERE {wf};"))
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        stats.insert("ROW_COUNT".to_string(), cnt.unwrap_or(0).to_string());

        for col in sum_columns {
            let q_col = self.dialect.quote_ident(col);
            let sum_v: Option<String> = conn
                .query_first(format!(
                    "SELECT CAST(COALESCE(SUM({q_col}), 0) AS CHAR) FROM {q_tbl} WHERE {wf};"
                ))
                .await
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            stats.insert(
                format!("SUM({col})"),
                sum_v.unwrap_or_else(|| "0".to_string()),
            );
        }
        let _ = conn.disconnect().await;
        Ok(stats)
    }
}

#[async_trait]
impl TargetLifecycleHooks for MysqlConnector {
    async fn ensure_schema_and_create_table(
        &self,
        cfg: &ResolvedConnectionConfig,
        spec: &TargetTableDdlSpec,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, &spec.schema).to_string();
        let mut eff_spec = spec.clone();
        eff_spec.schema = sch.clone();
        let q_sch = self.dialect.quote_ident(&sch);
        let _ = conn
            .query_drop(format!(
                "CREATE DATABASE IF NOT EXISTS {q_sch} DEFAULT CHARACTER SET utf8mb4;"
            ))
            .await;

        for stmt in self.dialect.generate_create_table_ddl(&eff_spec) {
            conn.query_drop(&stmt)
                .await
                .map_err(|e| MigratorError::Database(format!("MySQL 自动建表失败: {e}")))?;
        }
        let _ = conn.disconnect().await;
        log(&format!(
            "[DDL自动建表] MySQL 目标表 {sch}.{} 创建成功。",
            spec.table
        ));
        Ok(())
    }

    async fn execute_pre_action(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        action: TargetPreAction,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let q_tbl = self.dialect.qualify_table(sch, table);
        match action {
            TargetPreAction::Append => {}
            TargetPreAction::Truncate => {
                log(&format!(
                    "[目标表前置策略] 正在清空 MySQL 表 {sch}.{table} (TRUNCATE)..."
                ));
                conn.query_drop(format!("TRUNCATE TABLE {q_tbl};"))
                    .await
                    .map_err(|e| MigratorError::Database(e.to_string()))?;
            }
            TargetPreAction::DropCreate => {
                log(&format!(
                    "[目标表前置策略] 正在删除 MySQL 表 {sch}.{table} (DROP TABLE)..."
                ));
                conn.query_drop(format!("DROP TABLE IF EXISTS {q_tbl};"))
                    .await
                    .map_err(|e| MigratorError::Database(e.to_string()))?;
            }
        }
        let _ = conn.disconnect().await;
        Ok(())
    }

    async fn fetch_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<IndexBackupPayload> {
        let ir = self.inspect_table_schema(cfg, schema, table).await?;
        Ok(IndexBackupPayload {
            schema: ir.schema,
            table: ir.table,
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
        let mut conn = Self::open_conn(cfg).await?;
        for idx in &payload.indexes {
            log(&format!("[卸载索引] 正在执行: {}", idx.drop_ddl));
            if let Err(e) = conn.query_drop(&idx.drop_ddl).await {
                log(&format!("[卸载索引提示] {} 跳过: {e}", idx.name));
            }
        }
        let _ = conn.disconnect().await;
        Ok(())
    }

    async fn rebuild_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        run_analyze: bool,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let mut conn = Self::open_conn(cfg).await?;
        for idx in &payload.indexes {
            let t0 = Instant::now();
            log(&format!("[重建索引] 正在重建: {}", idx.rebuild_ddl));
            match conn.query_drop(&idx.rebuild_ddl).await {
                Ok(_) => log(&format!(
                    "[重建索引] {} 重建成功，耗时 {:.2}s",
                    idx.name,
                    t0.elapsed().as_secs_f64()
                )),
                Err(e) => log(&format!("[重建索引提示] {} 跳过: {e}", idx.name)),
            }
        }
        let _ = conn.disconnect().await;
        if run_analyze && !payload.table.is_empty() {
            let _ = self
                .analyze_table(cfg, &payload.schema, &payload.table, log)
                .await;
        }
        Ok(())
    }

    async fn analyze_table(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let mut conn = Self::open_conn(cfg).await?;
        let sch = Self::effective_schema(cfg, schema);
        let q_tbl = self.dialect.qualify_table(sch, table);
        let t0 = Instant::now();
        let _ = conn.query_drop(format!("ANALYZE TABLE {q_tbl};")).await;
        let _ = conn.disconnect().await;
        log(&format!(
            "[统计信息] MySQL ANALYZE TABLE {q_tbl} 完成，耗时 {:.2}s",
            t0.elapsed().as_secs_f64()
        ));
        Ok(())
    }
}

#[async_trait]
impl ServerSessionRadar for MysqlConnector {
    async fn query_active_sessions(
        &self,
        cfg: &ResolvedConnectionConfig,
        include_all_active: bool,
    ) -> MigratorResult<Vec<ServerSessionRow>> {
        let mut conn = Self::open_conn(cfg).await?;
        let self_id: u64 = conn
            .query_first("SELECT CONNECTION_ID();")
            .await
            .ok()
            .flatten()
            .unwrap_or(0);
        let sql = if include_all_active {
            "SELECT ID, COALESCE(USER,''), COALESCE(HOST,''), COALESCE(COMMAND,''), COALESCE(TIME,0), COALESCE(STATE,''), COALESCE(INFO,'') FROM information_schema.PROCESSLIST WHERE COMMAND <> 'Sleep' ORDER BY TIME DESC LIMIT 50;"
        } else {
            "SELECT ID, COALESCE(USER,''), COALESCE(HOST,''), COALESCE(COMMAND,''), COALESCE(TIME,0), COALESCE(STATE,''), COALESCE(INFO,'') FROM information_schema.PROCESSLIST WHERE COMMAND <> 'Sleep' AND INFO IS NOT NULL ORDER BY TIME DESC LIMIT 50;"
        };
        let rows: Vec<(u64, String, String, String, i64, String, String)> =
            conn.query(sql).await.unwrap_or_default();
        let _ = conn.disconnect().await;

        Ok(rows
            .into_iter()
            .filter(|(id, ..)| *id != self_id)
            .map(
                |(pid, user, host, cmd, elapsed, state, info)| ServerSessionRow {
                    pid: pid as i64,
                    username: user,
                    app_name: "MySQL".to_string(),
                    client_ip: host,
                    state: "active".to_string(),
                    wait_info: if state.is_empty() {
                        "CPU/Running".to_string()
                    } else {
                        state
                    },
                    elapsed_sec: elapsed,
                    copy_cmd: cmd,
                    server_rows: 0,
                    server_bytes: 0,
                    full_query: info.split_whitespace().collect::<Vec<_>>().join(" "),
                },
            )
            .collect())
    }

    async fn cancel_backend_pid(
        &self,
        cfg: &ResolvedConnectionConfig,
        pid: i64,
        terminate: bool,
    ) -> MigratorResult<bool> {
        let mut conn = Self::open_conn(cfg).await?;
        let cmd = if terminate {
            format!("KILL {pid};")
        } else {
            format!("KILL QUERY {pid};")
        };
        let res = conn.query_drop(cmd).await.is_ok();
        let _ = conn.disconnect().await;
        Ok(res)
    }
}

#[async_trait]
impl DatabaseConnector for MysqlConnector {
    fn db_kind(&self) -> DbKind {
        self.kind
    }

    fn capabilities(&self) -> DialectCapabilities {
        DialectCapabilities {
            db_kind: self.kind,
            display_name: match self.kind {
                DbKind::Mariadb => "MariaDB".to_string(),
                DbKind::Tidb => "TiDB (MySQL Compatible)".to_string(),
                DbKind::OceanbaseMysql => "OceanBase (MySQL Mode)".to_string(),
                _ => "MySQL".to_string(),
            },
            default_port: self.kind.default_port(),
            runtime_enabled: true,
            supports_schemas: true,
            supports_native_copy_wire: false,
            wire_family: None,
            supports_server_side_insert_select: false,
            supports_transactional_ddl: false,
            supports_unlogged_table: false,
            supports_autovacuum_toggle: false,
            supports_distribution_key: false,
            supports_partition_sharding: true,
            supports_replication_lag_probe: false,
            supports_session_radar: true,
            supports_out_of_band_cancel: true,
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
        let mut conn = Self::open_conn(cfg).await?;
        let ver: String = conn
            .query_first("SELECT VERSION();")
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?
            .unwrap_or_else(|| "MySQL".to_string());
        let _ = conn.disconnect().await;

        let vl = ver.to_lowercase();
        let detected = if vl.contains("tidb") {
            DbKind::Tidb
        } else if vl.contains("mariadb") {
            DbKind::Mariadb
        } else if vl.contains("oceanbase") {
            DbKind::OceanbaseMysql
        } else {
            DbKind::Mysql
        };
        Ok(ConnectionTestResult {
            version: ver,
            detected_type: detected,
        })
    }

    async fn probe_capacity(
        &self,
        cfg: &ResolvedConnectionConfig,
    ) -> MigratorResult<ServerCapacity> {
        let mut conn = Self::open_conn(cfg).await?;
        let mut cap = ServerCapacity {
            engine: self.kind,
            ..Default::default()
        };

        if let Ok(Some(ver)) = conn.query_first::<String, _>("SELECT VERSION();").await {
            cap.version_short = ver.chars().take(75).collect();
        }
        if let Ok(Some((_, max_c))) = conn
            .query_first::<(String, String), _>("SHOW VARIABLES LIKE 'max_connections';")
            .await
        {
            if let Ok(n) = max_c.parse::<u32>() {
                cap.max_connections = n;
            }
        }
        if let Ok(Some((_, active_c))) = conn
            .query_first::<(String, String), _>("SHOW STATUS LIKE 'Threads_connected';")
            .await
        {
            if let Ok(n) = active_c.parse::<u32>() {
                cap.active_connections = n.max(1);
            }
        }
        if let Ok(Some((_, buf_sz))) = conn
            .query_first::<(String, String), _>("SHOW VARIABLES LIKE 'innodb_buffer_pool_size';")
            .await
        {
            if let Ok(bytes) = buf_sz.parse::<u64>() {
                cap.shared_buffers = format_pretty_bytes(bytes);
            }
        }
        let _ = conn.disconnect().await;

        cap.free_connections = cap
            .max_connections
            .saturating_sub(cap.active_connections)
            .max(1);
        Ok(cap)
    }

    async fn open_batch_reader(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[ColumnMetadata],
        where_clause: &str,
        batch_size: usize,
        cancel_token: CancellationToken,
    ) -> MigratorResult<Box<dyn ShardBatchReader>> {
        let mut conn = Self::open_conn(cfg).await?;
        let conn_id: u64 = conn
            .query_first("SELECT CONNECTION_ID();")
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?
            .unwrap_or(0);
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(MysqlCancelHandle {
            cfg: cfg.clone(),
            connection_id: conn_id,
        });

        let batch_schema = Arc::new(BatchSchema {
            columns: columns
                .iter()
                .map(|c| BatchColumnSpec {
                    name: c.column_name.clone(),
                    canonical_type: c
                        .canonical_type
                        .clone()
                        .unwrap_or_else(|| parse_source_type(self.kind, &c.data_type)),
                })
                .collect(),
        });

        let sch = Self::effective_schema(cfg, schema);
        let q_tbl = self.dialect.qualify_table(sch, table);
        let q_cols = columns
            .iter()
            .map(|c| self.dialect.quote_ident(&c.column_name))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {q_cols} FROM {q_tbl} WHERE {where_clause};");

        let (tx, rx) = mpsc::channel(4);
        let schema_clone = Arc::clone(&batch_schema);

        tokio::spawn(async move {
            let run = async {
                let mut result = conn
                    .query_iter(&sql)
                    .await
                    .map_err(|e| MigratorError::Database(format!("MySQL 流式查询失败: {e}")))?;

                let col_count = schema_clone.columns.len();
                let mut rows_buf: Vec<Vec<CellValue>> = Vec::with_capacity(batch_size.max(256));

                if let Some(mut stream) = result
                    .stream::<mysql_async::Row>()
                    .await
                    .map_err(|e| MigratorError::Database(e.to_string()))?
                {
                    loop {
                        let next = tokio::select! {
                            _ = cancel_token.cancelled() => {
                                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                            }
                            item = stream.next() => item,
                        };
                        match next {
                            Some(Ok(row)) => {
                                let raw_vals = row.unwrap_raw();
                                let mut out_row = Vec::with_capacity(col_count);
                                for (i, spec) in schema_clone.columns.iter().enumerate() {
                                    let mv = raw_vals
                                        .get(i)
                                        .and_then(|v| v.clone())
                                        .unwrap_or(MyValue::NULL);
                                    out_row.push(mysql_value_to_cell(mv, &spec.canonical_type));
                                }
                                rows_buf.push(out_row);
                                if rows_buf.len() >= batch_size.max(256) {
                                    let batch = CanonicalBatch::from_rows(
                                        Arc::clone(&schema_clone),
                                        std::mem::take(&mut rows_buf),
                                    );
                                    if tx.send(Ok(batch)).await.is_err() {
                                        return Ok(());
                                    }
                                }
                            }
                            Some(Err(e)) => {
                                return Err(MigratorError::Database(e.to_string()));
                            }
                            None => break,
                        }
                    }
                }

                if !rows_buf.is_empty() {
                    let batch = CanonicalBatch::from_rows(schema_clone, rows_buf);
                    let _ = tx.send(Ok(batch)).await;
                }
                drop(result);
                let _ = conn.disconnect().await;
                Ok(())
            }
            .await;

            if let Err(e) = run {
                let _ = tx.send(Err(e)).await;
            }
        });

        Ok(Box::new(MysqlBatchReader {
            schema: batch_schema,
            cancel_handle,
            rx,
        }))
    }

    async fn open_batch_writer(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[ColumnMetadata],
        cancel_token: CancellationToken,
    ) -> MigratorResult<Box<dyn ShardBatchWriter>> {
        let mut conn = Self::open_conn(cfg).await?;
        let conn_id: u64 = conn
            .query_first("SELECT CONNECTION_ID();")
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?
            .unwrap_or(0);
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(MysqlCancelHandle {
            cfg: cfg.clone(),
            connection_id: conn_id,
        });

        let sch = Self::effective_schema(cfg, schema);
        let q_tbl = self.dialect.qualify_table(sch, table);
        let q_cols = columns
            .iter()
            .map(|c| self.dialect.quote_ident(&c.column_name))
            .collect::<Vec<_>>()
            .join(", ");
        let col_count = columns.len().max(1);
        // Stay safely below MySQL's 65,535 prepared-statement placeholder limit & max_allowed_packet
        let rows_per_insert = (30_000 / col_count).clamp(1, 1000);
        let single_row_ph = format!("({})", vec!["?"; col_count].join(","));

        let (tx, mut rx) = mpsc::channel::<MyWriterMsg>(4);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let res: MigratorResult<TransferMetrics> = async {
                let _ = conn.query_drop("SET SESSION unique_checks = 0;").await;
                let _ = conn.query_drop("SET SESSION foreign_key_checks = 0;").await;
                let mut db_tx = conn
                    .start_transaction(TxOpts::default())
                    .await
                    .map_err(|e| MigratorError::Database(e.to_string()))?;

                let mut total_rows = 0u64;
                let mut total_bytes = 0u64;
                let mut should_commit = false;

                while let Some(msg) = tokio::select! {
                    _ = cancel_token.cancelled() => Some(MyWriterMsg::Rollback),
                    m = rx.recv() => m,
                } {
                    match msg {
                        MyWriterMsg::Batch(batch) => {
                            total_rows += batch.row_count as u64;
                            total_bytes += batch.estimated_bytes as u64;
                            let mut offset = 0usize;
                            while offset < batch.row_count {
                                if cancel_token.is_cancelled() {
                                    should_commit = false;
                                    break;
                                }
                                let end = (offset + rows_per_insert).min(batch.row_count);
                                let chunk_rows = end - offset;
                                let values_clause =
                                    vec![single_row_ph.as_str(); chunk_rows].join(",");
                                let sql = format!(
                                    "INSERT INTO {q_tbl} ({q_cols}) VALUES {values_clause}"
                                );
                                let mut params_vec = Vec::with_capacity(chunk_rows * col_count);
                                for r in offset..end {
                                    for col in batch.columns.iter().take(col_count) {
                                        params_vec.push(cell_to_mysql_value(&col[r]));
                                    }
                                }
                                if let Err(e) =
                                    db_tx.exec_drop(&sql, Params::Positional(params_vec)).await
                                {
                                    let _ = db_tx.rollback().await;
                                    let _ = conn.disconnect().await;
                                    return Err(MigratorError::Database(format!(
                                        "MySQL 批量写入失败: {e}"
                                    )));
                                }
                                offset = end;
                            }
                        }
                        MyWriterMsg::Commit => {
                            should_commit = true;
                            break;
                        }
                        MyWriterMsg::Rollback => {
                            should_commit = false;
                            break;
                        }
                    }
                }

                if should_commit && !cancel_token.is_cancelled() {
                    db_tx
                        .commit()
                        .await
                        .map_err(|e| MigratorError::Database(format!("MySQL 事务提交失败: {e}")))?;
                    let _ = conn.disconnect().await;
                    Ok(TransferMetrics {
                        rows: total_rows,
                        bytes: total_bytes,
                    })
                } else {
                    let _ = db_tx.rollback().await;
                    let _ = conn.disconnect().await;
                    if cancel_token.is_cancelled() {
                        Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()))
                    } else {
                        Ok(TransferMetrics::default())
                    }
                }
            }
            .await;

            let _ = done_tx.send(res);
        });

        Ok(Box::new(MysqlBatchWriter {
            cancel_handle,
            tx,
            done_rx,
        }))
    }

    fn lifecycle_hooks(&self) -> Option<&dyn TargetLifecycleHooks> {
        Some(self)
    }

    fn session_radar(&self) -> Option<&dyn ServerSessionRadar> {
        Some(self)
    }
}

fn format_pretty_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}
