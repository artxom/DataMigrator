//! PostgreSQL & Huawei Cloud DWS (GaussDB / openGauss) Connector.
//! Provides Tier 1 server-side SQL, Tier 2 zero-parse COPY Bytes streaming,
//! Tier 3 heterogeneous cursor-read / COPY-write, native `PQcancel`, WAL lag probe,
//! full index lifecycle protection, and `pg_stat_activity` + `pg_stat_progress_copy` radar.

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use chrono::Local;
use futures::{SinkExt, StreamExt};
use migrator_model::{
    BatchColumnSpec, BatchSchema, CanonicalBatch, CanonicalType, CellValue, ColumnMetadata,
    ConstraintMetadata, DbKind, IndexBackupPayload, IndexMetadata, MigratorError, MigratorResult,
    ResolvedConnectionConfig, ServerCapacity, ServerSessionRow, TableSchemaIR, TableSummary,
    TargetPreAction,
};
use migrator_pipeline::CsvRowCounter;
use migrator_spi::{
    ConnectionTestResult, DatabaseConnector, DialectCapabilities, LogCallback, MetadataInspector,
    NativeCancelHandle, RawWireCopySupport, ReplicationLagProbe, ServerSessionRadar,
    ShardBatchReader, ShardBatchWriter, SqlDialect, TargetLifecycleHooks, TargetTableDdlSpec,
    TransferMetrics, WireFamily,
};
use migrator_type_system::{parse_source_type, GenericSqlDialect, PG_DWS_HIDDEN_COLUMNS};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_postgres::{CancelToken, Client, Config, NoTls};
use tokio_util::sync::CancellationToken;

/// Native out-of-band `PQcancel` handle backed by `tokio_postgres::CancelToken`.
struct PgCancelHandle {
    token: CancelToken,
}

#[async_trait]
impl NativeCancelHandle for PgCancelHandle {
    async fn cancel(&self) -> MigratorResult<()> {
        self.token
            .cancel_query(NoTls)
            .await
            .map_err(|e| MigratorError::Database(format!("PQcancel 失败: {e}")))
    }
}

/// Shared PostgreSQL/DWS connector parameterized by `DbKind` (`DbKind::Pg` or `DbKind::Dws`).
pub struct PostgresConnector {
    kind: DbKind,
    dialect: GenericSqlDialect,
}

impl PostgresConnector {
    pub fn postgres() -> Self {
        Self {
            kind: DbKind::Pg,
            dialect: GenericSqlDialect::new(DbKind::Pg),
        }
    }

    pub fn dws() -> Self {
        Self {
            kind: DbKind::Dws,
            dialect: GenericSqlDialect::new(DbKind::Dws),
        }
    }

    pub fn kingbase() -> Self {
        Self {
            kind: DbKind::Kingbase,
            dialect: GenericSqlDialect::new(DbKind::Kingbase),
        }
    }

    async fn connect(
        cfg: &ResolvedConnectionConfig,
        connect_timeout_secs: u64,
        app_name: &str,
    ) -> MigratorResult<Client> {
        let mut pg_cfg = Config::new();
        pg_cfg
            .host(cfg.host.trim())
            .port(cfg.port)
            .dbname(cfg.dbname.trim())
            .user(cfg.user.trim())
            .password(cfg.password_plaintext())
            .application_name(app_name)
            .connect_timeout(Duration::from_secs(connect_timeout_secs));

        let (client, connection) = pg_cfg
            .connect(NoTls)
            .await
            .map_err(|e| MigratorError::Database(format!("连接 PG/DWS 失败: {e}")))?;

        tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(client)
    }

    async fn fetch_clean_user_columns(
        client: &Client,
        dialect_kind: DbKind,
        schema: &str,
        table: &str,
    ) -> MigratorResult<Vec<ColumnMetadata>> {
        let rows = client
            .query(
                r#"
                SELECT a.attname AS column_name,
                       pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                       a.attnotnull AS not_null,
                       pg_get_expr(d.adbin, d.adrelid) AS column_default
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attnum ASC;
                "#,
                &[&schema, &table],
            )
            .await
            .map_err(|e| MigratorError::Database(format!("读取表字段元数据失败: {e}")))?;

        let mut cols = Vec::with_capacity(rows.len());
        for r in rows {
            let cname: String = r.get(0);
            let cname_lower = cname.trim().to_lowercase();
            if PG_DWS_HIDDEN_COLUMNS.contains(&cname_lower.as_str())
                || cname.starts_with("........pg.dropped")
            {
                continue;
            }
            let dtype: String = r.get(1);
            let not_null: bool = r.get(2);
            let col_default: Option<String> = r.get(3);
            let ct = parse_source_type(dialect_kind, &dtype);
            cols.push(ColumnMetadata {
                column_name: cname,
                data_type: dtype,
                canonical_type: Some(ct),
                not_null,
                column_default: col_default,
                comment: None,
            });
        }
        Ok(cols)
    }

    async fn fetch_indexes_and_constraints_on_client(
        &self,
        client: &Client,
        schema: &str,
        table: &str,
    ) -> MigratorResult<IndexBackupPayload> {
        let q_tbl = self.dialect.qualify_table(schema, table);
        let q_sch = self.dialect.quote_ident(schema);

        let con_rows = client
            .query(
                r#"
                SELECT con.conname AS constraint_name,
                       con.contype::text AS constraint_type,
                       pg_get_constraintdef(con.oid) AS constraint_def
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND con.contype IN ('p', 'u')
                ORDER BY con.contype ASC, con.conname ASC;
                "#,
                &[&schema, &table],
            )
            .await
            .map_err(|e| MigratorError::Database(format!("查询表约束失败: {e}")))?;

        let mut constraint_names = HashSet::new();
        let mut constraints = Vec::new();
        for r in con_rows {
            let c_name: String = r.get(0);
            let c_type: String = r.get(1);
            let c_def: String = r.get(2);
            let q_con = self.dialect.quote_ident(&c_name);
            constraint_names.insert(c_name.clone());
            constraints.push(ConstraintMetadata {
                name: c_name,
                constraint_type: c_type,
                definition: c_def.clone(),
                drop_ddl: format!("ALTER TABLE {q_tbl} DROP CONSTRAINT IF EXISTS {q_con};"),
                rebuild_ddl: format!("ALTER TABLE {q_tbl} ADD CONSTRAINT {q_con} {c_def};"),
            });
        }

        let idx_rows = client
            .query(
                r#"
                SELECT indexname, indexdef
                FROM pg_indexes
                WHERE schemaname = $1 AND tablename = $2
                ORDER BY indexname ASC;
                "#,
                &[&schema, &table],
            )
            .await
            .map_err(|e| MigratorError::Database(format!("查询表索引失败: {e}")))?;

        let mut indexes = Vec::new();
        for r in idx_rows {
            let idx_name: String = r.get(0);
            if constraint_names.contains(&idx_name) {
                continue;
            }
            let raw_def: String = r.get(1);
            let idx_def = format!("{};", raw_def.trim_end_matches(';'));
            let q_idx = self.dialect.quote_ident(&idx_name);
            indexes.push(IndexMetadata {
                name: idx_name,
                indexdef: idx_def.clone(),
                drop_ddl: format!("DROP INDEX IF EXISTS {q_sch}.{q_idx};"),
                rebuild_ddl: idx_def,
            });
        }

        Ok(IndexBackupPayload {
            schema: schema.to_string(),
            table: table.to_string(),
            backed_up_at: Local::now().format("%Y-%m-%dT%H:%M:%S").to_string(),
            constraints,
            indexes,
        })
    }
}

// ============================================================================
// Tier 3 Batch Reader & Bulk COPY Writer
// ============================================================================

struct PgBatchReader {
    schema: Arc<BatchSchema>,
    cancel_handle: Arc<dyn NativeCancelHandle>,
    rx: mpsc::Receiver<MigratorResult<CanonicalBatch>>,
}

#[async_trait]
impl ShardBatchReader for PgBatchReader {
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

struct PgCopyBatchWriter {
    cancel_handle: Arc<dyn NativeCancelHandle>,
    tx: mpsc::Sender<WriterMsg>,
    done_rx: tokio::sync::oneshot::Receiver<MigratorResult<TransferMetrics>>,
}

enum WriterMsg {
    CsvChunk(Bytes, u64),
    Commit,
    Rollback,
}

#[async_trait]
impl ShardBatchWriter for PgCopyBatchWriter {
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>> {
        Some(Arc::clone(&self.cancel_handle))
    }

    async fn write_batch(&mut self, batch: CanonicalBatch) -> MigratorResult<TransferMetrics> {
        let rows = batch.row_count as u64;
        let csv_bytes = encode_batch_as_pg_copy_csv(&batch);
        let byte_len = csv_bytes.len() as u64;
        self.tx
            .send(WriterMsg::CsvChunk(csv_bytes, rows))
            .await
            .map_err(|_| MigratorError::Database("PG COPY 写入通道已提前关闭".into()))?;
        Ok(TransferMetrics {
            rows,
            bytes: byte_len,
        })
    }

    async fn commit(self: Box<Self>) -> MigratorResult<TransferMetrics> {
        let _ = self.tx.send(WriterMsg::Commit).await;
        drop(self.tx);
        self.done_rx
            .await
            .map_err(|_| MigratorError::Database("PG COPY 提交状态丢失".into()))?
    }

    async fn rollback(self: Box<Self>) -> MigratorResult<()> {
        let _ = self.tx.send(WriterMsg::Rollback).await;
        drop(self.tx);
        let _ = self.done_rx.await;
        Ok(())
    }
}

/// Encode a `CanonicalBatch` into PostgreSQL `COPY ... WITH (FORMAT csv, NULL '\N')` bytes,
/// preserving exact distinction between `NULL` (`\N` unquoted) and empty string `""` (quoted `""`).
fn encode_batch_as_pg_copy_csv(batch: &CanonicalBatch) -> Bytes {
    let mut out = BytesMut::with_capacity(batch.estimated_bytes.max(4096));

    for r in 0..batch.row_count {
        for (c, col) in batch.columns.iter().enumerate() {
            if c > 0 {
                out.extend_from_slice(b",");
            }
            match &col[r] {
                CellValue::Null => out.extend_from_slice(b"\\N"),
                CellValue::Bool(b) => out.extend_from_slice(if *b { b"t" } else { b"f" }),
                CellValue::Int64(v) => out.extend_from_slice(v.to_string().as_bytes()),
                CellValue::UInt64(v) => out.extend_from_slice(v.to_string().as_bytes()),
                CellValue::Float64(f) => out.extend_from_slice(f.to_string().as_bytes()),
                CellValue::Decimal(s) => out.extend_from_slice(s.as_bytes()),
                CellValue::Bytes(b) => {
                    out.extend_from_slice(b"\"\\\\x");
                    for byte in b {
                        out.extend_from_slice(format!("{byte:02x}").as_bytes());
                    }
                    out.extend_from_slice(b"\"");
                }
                CellValue::Text(s)
                | CellValue::Date(s)
                | CellValue::Time(s)
                | CellValue::Timestamp(s)
                | CellValue::Json(s)
                | CellValue::Uuid(s) => {
                    // Always quote string-like values so empty string `""` is never confused with `\N`
                    out.extend_from_slice(b"\"");
                    for byte in s.as_bytes() {
                        if *byte == b'"' {
                            out.extend_from_slice(b"\"\"");
                        } else {
                            out.extend_from_slice(&[*byte]);
                        }
                    }
                    out.extend_from_slice(b"\"");
                }
            }
        }
        out.extend_from_slice(b"\n");
    }
    out.freeze()
}

fn pg_text_to_cell(raw: Option<String>, ct: &CanonicalType) -> CellValue {
    let Some(s) = raw else {
        return CellValue::Null;
    };
    match ct {
        CanonicalType::Boolean => match s.as_str() {
            "t" | "true" | "1" => CellValue::Bool(true),
            "f" | "false" | "0" => CellValue::Bool(false),
            _ => CellValue::Text(s),
        },
        CanonicalType::Int8
        | CanonicalType::Int16
        | CanonicalType::Int32
        | CanonicalType::Int64 => s
            .parse::<i64>()
            .map(CellValue::Int64)
            .unwrap_or(CellValue::Text(s)),
        CanonicalType::UInt8
        | CanonicalType::UInt16
        | CanonicalType::UInt32
        | CanonicalType::UInt64 => s
            .parse::<u64>()
            .map(CellValue::UInt64)
            .unwrap_or(CellValue::Text(s)),
        CanonicalType::Float32 | CanonicalType::Float64 => s
            .parse::<f64>()
            .map(CellValue::Float64)
            .unwrap_or(CellValue::Text(s)),
        CanonicalType::Decimal { .. } => CellValue::Decimal(s),
        CanonicalType::Date => CellValue::Date(s),
        CanonicalType::Time { .. } => CellValue::Time(s),
        CanonicalType::Timestamp { .. } => CellValue::Timestamp(s),
        CanonicalType::Json { .. } => CellValue::Json(s),
        CanonicalType::Uuid => CellValue::Uuid(s),
        CanonicalType::Binary { .. } | CanonicalType::Varbinary { .. } | CanonicalType::Blob => {
            if let Some(hex_s) = s.strip_prefix("\\x") {
                if let Ok(bytes) = decode_hex_bytes(hex_s) {
                    return CellValue::Bytes(bytes);
                }
            }
            CellValue::Bytes(s.into_bytes())
        }
        _ => CellValue::Text(s),
    }
}

fn decode_hex_bytes(s: &str) -> Result<Vec<u8>, ()> {
    if !s.len().is_multiple_of(2) {
        return Err(());
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let b = s.as_bytes();
    for i in (0..b.len()).step_by(2) {
        let hi = (b[i] as char).to_digit(16).ok_or(())?;
        let lo = (b[i + 1] as char).to_digit(16).ok_or(())?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

// ============================================================================
// SPI Implementations
// ============================================================================

#[async_trait]
impl MetadataInspector for PostgresConnector {
    async fn list_schemas(&self, cfg: &ResolvedConnectionConfig) -> MigratorResult<Vec<String>> {
        let client = Self::connect(cfg, 8, "HeteroMigrator_Meta").await?;
        let rows = client
            .query(
                r#"
                SELECT nspname
                FROM pg_namespace
                WHERE nspname NOT LIKE 'pg_temp%'
                  AND nspname NOT LIKE 'pg_toast%'
                  AND nspname NOT IN (
                      'pg_catalog', 'information_schema', 'cstore',
                      'dbms_om', 'dbe_perf', 'pkg_service', 'snapshot', 'dbe_pldeveloper'
                  )
                ORDER BY
                  CASE WHEN nspname = 'public' THEN 0 ELSE 1 END,
                  nspname ASC;
                "#,
                &[],
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;

        let list: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        Ok(if list.is_empty() {
            vec!["public".to_string()]
        } else {
            list
        })
    }

    async fn list_tables_fast(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
    ) -> MigratorResult<Vec<TableSummary>> {
        let client = Self::connect(cfg, 8, "HeteroMigrator_Meta").await?;
        let rows = client
            .query(
                r#"
                SELECT c.relname AS table_name,
                       GREATEST(c.reltuples::bigint, 0) AS est_rows,
                       pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size,
                       (SELECT COUNT(*) FROM pg_index i WHERE i.indrelid = c.oid) AS index_count
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
                ORDER BY c.reltuples DESC, c.relname ASC;
                "#,
                &[&schema],
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;

        Ok(rows
            .into_iter()
            .map(|r| TableSummary {
                table_name: r.get(0),
                est_rows: r.get::<_, i64>(1).max(0) as u64,
                total_size: r.get(2),
                index_count: r.get::<_, i64>(3).max(0) as u64,
            })
            .collect())
    }

    async fn table_exists(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<bool> {
        let client = Self::connect(cfg, 8, "HeteroMigrator_Meta").await?;
        let row = client
            .query_one(
                r#"
                SELECT EXISTS (
                    SELECT 1 FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')
                );
                "#,
                &[&schema, &table],
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        Ok(row.get(0))
    }

    async fn get_table_estimated_rows(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<u64> {
        let client = Self::connect(cfg, 8, "HeteroMigrator_Meta").await?;
        let row = client
            .query_opt(
                r#"
                SELECT GREATEST(c.reltuples::bigint, 0)
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
                LIMIT 1;
                "#,
                &[&schema, &table],
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        Ok(row.map(|r| r.get::<_, i64>(0).max(0) as u64).unwrap_or(0))
    }

    async fn inspect_table_schema(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<TableSchemaIR> {
        let client = Self::connect(cfg, 8, "HeteroMigrator_Meta").await?;
        let columns = Self::fetch_clean_user_columns(&client, self.kind, schema, table).await?;
        let idx_meta = self
            .fetch_indexes_and_constraints_on_client(&client, schema, table)
            .await?;

        // 3-tier DWS distribution key probe: getdistributekey() -> pgxc_class -> PK -> first col
        let mut dist_key = String::new();
        if let Ok(Some(row)) = client
            .query_opt(
                r#"
                SELECT pg_catalog.getdistributekey(c.oid)::text
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
                LIMIT 1;
                "#,
                &[&schema, &table],
            )
            .await
        {
            if let Ok(Some(dk_raw)) = row.try_get::<_, Option<String>>(0) {
                if let Some(first) = dk_raw.split(',').next() {
                    let clean = first.trim().trim_matches('"');
                    if !clean.is_empty() {
                        dist_key = clean.to_string();
                    }
                }
            }
        }

        if dist_key.is_empty() && self.kind == DbKind::Dws {
            if let Ok(Some(row)) = client
                .query_opt(
                    r#"
                    SELECT a.attname
                    FROM pgxc_class xc
                    JOIN pg_class c ON c.oid = xc.pcrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = xc.pcattnum[0]
                    WHERE n.nspname = $1 AND c.relname = $2 AND xc.pclocatortype = 'H'
                    LIMIT 1;
                    "#,
                    &[&schema, &table],
                )
                .await
            {
                if let Ok(name) = row.try_get::<_, String>(0) {
                    dist_key = name;
                }
            }
        }

        let mut pk_col = String::new();
        if let Ok(Some(row)) = client
            .query_opt(
                r#"
                SELECT a.attname
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
                WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary
                ORDER BY a.attnum ASC
                LIMIT 1;
                "#,
                &[&schema, &table],
            )
            .await
        {
            if let Ok(name) = row.try_get::<_, String>(0) {
                pk_col = name;
            }
        }

        let best_col = if !dist_key.is_empty() {
            dist_key.clone()
        } else if !pk_col.is_empty() {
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
                if dt.contains("int")
                    || dt.contains("serial")
                    || dt.contains("numeric")
                    || dt.contains("decimal")
                {
                    "NUMERIC"
                } else {
                    "HASH_MOD"
                }
            })
            .unwrap_or("HASH_MOD")
            .to_string();

        Ok(TableSchemaIR {
            dialect: self.kind,
            schema: schema.to_string(),
            table: table.to_string(),
            columns,
            dist_key,
            pk_col,
            recommended_col: best_col,
            recommended_mode: best_mode,
            constraints: idx_meta.constraints,
            indexes: idx_meta.indexes,
        })
    }

    async fn query_numeric_bounds(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        column: &str,
    ) -> MigratorResult<Option<(i128, i128)>> {
        let client = Self::connect(cfg, 10, "HeteroMigrator_Bounds").await?;
        let q_tbl = self.dialect.qualify_table(schema, table);
        let q_col = self.dialect.quote_ident(column);
        let sql = format!("SELECT MIN({q_col})::bigint, MAX({q_col})::bigint FROM {q_tbl};");
        let row = client
            .query_one(&sql, &[])
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let min_v: Option<i64> = row.get(0);
        let max_v: Option<i64> = row.get(1);
        Ok(match (min_v, max_v) {
            (Some(a), Some(b)) => Some((i128::from(a), i128::from(b))),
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
        let client = Self::connect(cfg, 15, "HeteroMigrator_Recon").await?;
        let q_tbl = self.dialect.qualify_table(schema, table);
        let wf = if where_filter.trim().is_empty() {
            "1=1"
        } else {
            where_filter.trim()
        };

        let mut stats = HashMap::new();
        let row = client
            .query_one(
                &format!("SELECT COUNT(1)::bigint FROM {q_tbl} WHERE {wf};"),
                &[],
            )
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let cnt: i64 = row.get(0);
        stats.insert("ROW_COUNT".to_string(), cnt.to_string());

        for col in sum_columns {
            let q_col = self.dialect.quote_ident(col);
            let sql =
                format!("SELECT COALESCE(SUM({q_col}::numeric), 0)::text FROM {q_tbl} WHERE {wf};");
            let r = client
                .query_one(&sql, &[])
                .await
                .map_err(|e| MigratorError::Database(e.to_string()))?;
            let val: String = r.get(0);
            stats.insert(format!("SUM({col})"), val);
        }
        Ok(stats)
    }
}

#[async_trait]
impl RawWireCopySupport for PostgresConnector {
    fn wire_family(&self) -> WireFamily {
        WireFamily::PgCopyCsv
    }

    async fn stream_copy_out(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[String],
        where_clause: &str,
        chunk_bytes: usize,
        tx: mpsc::Sender<Bytes>,
        cancel_token: CancellationToken,
        on_cancel_handle: Box<dyn FnOnce(Arc<dyn NativeCancelHandle>) + Send>,
    ) -> MigratorResult<TransferMetrics> {
        let client = Self::connect(cfg, 15, "DWS_PG_SrcCopy").await?;
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(PgCancelHandle {
            token: client.cancel_token(),
        });
        on_cancel_handle(cancel_handle);

        if cancel_token.is_cancelled() {
            return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
        }

        let q_cols = columns
            .iter()
            .map(|c| self.dialect.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let q_tbl = self.dialect.qualify_table(schema, table);
        let copy_sql = format!(
            "COPY (SELECT {q_cols} FROM {q_tbl} WHERE {where_clause}) TO STDOUT WITH (FORMAT csv)"
        );

        let stream = client
            .copy_out(&copy_sql)
            .await
            .map_err(|e| MigratorError::Database(format!("COPY TO STDOUT 失败: {e}")))?;
        futures::pin_mut!(stream);

        let coalesce = chunk_bytes.clamp(64 * 1024, 512 * 1024);
        let mut staging = BytesMut::with_capacity(coalesce);
        let mut row_counter = CsvRowCounter::new();
        let mut total_bytes = 0u64;

        loop {
            let next = tokio::select! {
                _ = cancel_token.cancelled() => {
                    return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                }
                item = stream.next() => item,
            };
            match next {
                Some(Ok(chunk)) => {
                    row_counter.feed(&chunk);
                    total_bytes += chunk.len() as u64;
                    staging.extend_from_slice(&chunk);
                    if staging.len() >= coalesce {
                        let out = staging.split().freeze();
                        tokio::select! {
                            _ = cancel_token.cancelled() => {
                                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                            }
                            sent = tx.send(out) => {
                                if sent.is_err() {
                                    return Err(MigratorError::ForceAborted("下游接收管道已关闭".into()));
                                }
                            }
                        }
                    }
                }
                Some(Err(e)) => {
                    return Err(MigratorError::Database(format!(
                        "源端 COPY 流读取失败: {e}"
                    )));
                }
                None => break,
            }
        }

        if !staging.is_empty() {
            let _ = tx.send(staging.freeze()).await;
        }

        Ok(TransferMetrics {
            rows: row_counter.total_rows(),
            bytes: total_bytes,
        })
    }

    async fn stream_copy_in(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[String],
        mut rx: mpsc::Receiver<Bytes>,
        cancel_token: CancellationToken,
        on_cancel_handle: Box<dyn FnOnce(Arc<dyn NativeCancelHandle>) + Send>,
    ) -> MigratorResult<TransferMetrics> {
        let mut client = Self::connect(cfg, 15, "DWS_PG_TgtCopy").await?;
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(PgCancelHandle {
            token: client.cancel_token(),
        });
        on_cancel_handle(cancel_handle);

        if cancel_token.is_cancelled() {
            return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
        }

        let tx = client
            .transaction()
            .await
            .map_err(|e| MigratorError::Database(format!("开启目标端事务失败: {e}")))?;

        let _ = tx.simple_query("SET LOCAL synchronous_commit = off;").await;

        let q_tbl = self.dialect.qualify_table(schema, table);
        let cols_clause = if columns.is_empty() {
            String::new()
        } else {
            let joined = columns
                .iter()
                .map(|c| self.dialect.quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            format!(" ({joined})")
        };
        let copy_sql = format!("COPY {q_tbl}{cols_clause} FROM STDIN WITH (FORMAT csv)");

        let mut total_bytes = 0u64;
        let mut row_counter = CsvRowCounter::new();
        let copy_result: MigratorResult<u64> =
            {
                let sink = tx.copy_in(&copy_sql).await.map_err(|e| {
                    MigratorError::Database(format!("COPY FROM STDIN 启动失败: {e}"))
                })?;
                futures::pin_mut!(sink);

                let mut aborted = false;
                let mut io_err: Option<MigratorError> = None;

                loop {
                    let next = tokio::select! {
                        _ = cancel_token.cancelled() => {
                            aborted = true;
                            break;
                        }
                        item = rx.recv() => item,
                    };
                    match next {
                        Some(chunk) => {
                            row_counter.feed(&chunk);
                            total_bytes += chunk.len() as u64;
                            if let Err(e) = sink.as_mut().send(chunk).await {
                                io_err = Some(MigratorError::Database(format!(
                                    "目标端 COPY 写入失败: {e}"
                                )));
                                break;
                            }
                        }
                        None => break,
                    }
                }

                if let Some(err) = io_err {
                    Err(err)
                } else if aborted || cancel_token.is_cancelled() {
                    Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()))
                } else {
                    sink.as_mut().finish().await.map_err(|e| {
                        MigratorError::Database(format!("目标端 COPY 结束提交失败: {e}"))
                    })
                }
            };

        let rows_inserted = match copy_result {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        };
        tx.commit()
            .await
            .map_err(|e| MigratorError::Database(format!("目标端事务 COMMIT 失败: {e}")))?;

        Ok(TransferMetrics {
            rows: rows_inserted.max(row_counter.total_rows()),
            bytes: total_bytes,
        })
    }

    async fn execute_server_side_insert_select(
        &self,
        cfg: &ResolvedConnectionConfig,
        src_schema: &str,
        src_table: &str,
        src_cols: &[String],
        tgt_schema: &str,
        tgt_table: &str,
        tgt_cols: &[String],
        where_clause: &str,
        cancel_token: CancellationToken,
        on_cancel_handle: Box<dyn FnOnce(Arc<dyn NativeCancelHandle>) + Send>,
    ) -> MigratorResult<u64> {
        let mut client = Self::connect(cfg, 15, "DWS_PG_ServerSQL").await?;
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(PgCancelHandle {
            token: client.cancel_token(),
        });
        on_cancel_handle(cancel_handle);

        let tx = client
            .transaction()
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let _ = tx.simple_query("SET LOCAL synchronous_commit = off;").await;

        let q_src = self.dialect.qualify_table(src_schema, src_table);
        let q_tgt = self.dialect.qualify_table(tgt_schema, tgt_table);
        let q_scols = src_cols
            .iter()
            .map(|c| self.dialect.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let q_tcols = tgt_cols
            .iter()
            .map(|c| self.dialect.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");

        let sql = format!(
            "INSERT INTO {q_tgt} ({q_tcols}) SELECT {q_scols} FROM {q_src} WHERE {where_clause};"
        );

        let exec_res = tokio::select! {
            _ = cancel_token.cancelled() => {
                let _ = tx.rollback().await;
                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            }
            r = tx.execute(&sql, &[]) => r,
        };

        let affected = match exec_res {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(MigratorError::Database(e.to_string()));
            }
        };
        tx.commit()
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        Ok(affected)
    }
}

#[async_trait]
impl TargetLifecycleHooks for PostgresConnector {
    async fn ensure_schema_and_create_table(
        &self,
        cfg: &ResolvedConnectionConfig,
        spec: &TargetTableDdlSpec,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let client = Self::connect(cfg, 10, "HeteroMigrator_DDL").await?;
        let q_sch = self.dialect.quote_ident(&spec.schema);
        client
            .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {q_sch};"))
            .await
            .map_err(|e| MigratorError::Database(format!("创建 Schema 失败: {e}")))?;

        let stmts = self.dialect.generate_create_table_ddl(spec);
        let create_sql = stmts.join("\n");
        if let Err(first_err) = client.batch_execute(&create_sql).await {
            if self.kind == DbKind::Dws {
                // Automatic fallback without DISTRIBUTE BY / ORIENTATION (v5.0 parity)
                let fallback_dialect = GenericSqlDialect::new(DbKind::Pg);
                let fb_sql = fallback_dialect.generate_create_table_ddl(spec).join("\n");
                client.batch_execute(&fb_sql).await.map_err(|e| {
                    MigratorError::Database(format!(
                        "目标建表失败 (回退亦失败): {e} | 原错: {first_err}"
                    ))
                })?;
            } else {
                return Err(MigratorError::Database(format!(
                    "目标自动建表失败: {first_err}"
                )));
            }
        }
        log(&format!(
            "[DDL自动建表] 目标表 {}.{} 创建成功。",
            spec.schema, spec.table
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
        let client = Self::connect(cfg, 10, "HeteroMigrator_PreAction").await?;
        let q_tbl = self.dialect.qualify_table(schema, table);
        match action {
            TargetPreAction::Append => {}
            TargetPreAction::Truncate => {
                log(&format!(
                    "[目标表前置策略] 正在清空目标表 {schema}.{table} (TRUNCATE)..."
                ));
                client
                    .batch_execute(&format!("TRUNCATE TABLE {q_tbl};"))
                    .await
                    .map_err(|e| MigratorError::Database(format!("TRUNCATE 失败: {e}")))?;
                log(&format!(
                    "[目标表前置策略] 目标表 {schema}.{table} 已清空。"
                ));
            }
            TargetPreAction::DropCreate => {
                log(&format!(
                    "[目标表前置策略] 正在删除目标表 {schema}.{table} (DROP TABLE CASCADE)..."
                ));
                client
                    .batch_execute(&format!("DROP TABLE IF EXISTS {q_tbl} CASCADE;"))
                    .await
                    .map_err(|e| MigratorError::Database(format!("DROP TABLE 失败: {e}")))?;
            }
        }
        Ok(())
    }

    async fn fetch_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<IndexBackupPayload> {
        let client = Self::connect(cfg, 10, "HeteroMigrator_Idx").await?;
        self.fetch_indexes_and_constraints_on_client(&client, schema, table)
            .await
    }

    async fn drop_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let client = Self::connect(cfg, 15, "HeteroMigrator_DropIdx").await?;
        // Secondary indexes first, then constraints (exact v5.0 safe order)
        for idx in &payload.indexes {
            log(&format!("[卸载索引] 正在执行: {}", idx.drop_ddl));
            if let Err(e) = client.batch_execute(&idx.drop_ddl).await {
                log(&format!("[卸载索引提示] 索引 {} 卸载跳过: {e}", idx.name));
            }
        }
        for con in &payload.constraints {
            log(&format!("[卸载约束] 正在执行: {}", con.drop_ddl));
            if let Err(e) = client.batch_execute(&con.drop_ddl).await {
                log(&format!("[卸载约束提示] 约束 {} 卸载跳过: {e}", con.name));
            }
        }
        Ok(())
    }

    async fn rebuild_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        run_analyze: bool,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let client = Self::connect(cfg, 30, "HeteroMigrator_RebuildIdx").await?;
        for tune in [
            "SET maintenance_work_mem = '2GB';",
            "SET max_parallel_maintenance_workers = 4;",
        ] {
            match client.batch_execute(tune).await {
                Ok(_) => log(&format!("[并行调优] 已执行会话参数: {tune}")),
                Err(e) => log(&format!("[并行调优] 参数 {tune} 自动跳过: {e}")),
            }
        }

        // Rebuild constraints first, then secondary indexes
        for con in &payload.constraints {
            let t0 = Instant::now();
            log(&format!("[重建约束] 正在重建: {}", con.rebuild_ddl));
            match client.batch_execute(&con.rebuild_ddl).await {
                Ok(_) => log(&format!(
                    "[重建约束] {} 重建成功，耗时 {:.2}s",
                    con.name,
                    t0.elapsed().as_secs_f64()
                )),
                Err(e) => log(&format!("[重建约束提示] {} 跳过: {e}", con.name)),
            }
        }

        for idx in &payload.indexes {
            let t0 = Instant::now();
            log(&format!("[重建索引] 正在并行重建: {}", idx.rebuild_ddl));
            match client.batch_execute(&idx.rebuild_ddl).await {
                Ok(_) => log(&format!(
                    "[重建索引] {} 重建成功，耗时 {:.2}s",
                    idx.name,
                    t0.elapsed().as_secs_f64()
                )),
                Err(e) => log(&format!("[重建索引提示] {} 跳过: {e}", idx.name)),
            }
        }

        if !payload.table.is_empty() {
            let _ = self
                .set_autovacuum(cfg, &payload.schema, &payload.table, true, log)
                .await;
            if run_analyze {
                let _ = self
                    .analyze_table(cfg, &payload.schema, &payload.table, log)
                    .await;
            }
        }
        Ok(())
    }

    async fn set_autovacuum(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        enabled: bool,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let client = Self::connect(cfg, 10, "HeteroMigrator_Opt").await?;
        let flag = if enabled { "true" } else { "false" };
        let q_tbl = self.dialect.qualify_table(schema, table);
        let sql = format!(
            "ALTER TABLE {q_tbl} SET (autovacuum_enabled = {flag}, toast.autovacuum_enabled = {flag});"
        );
        match client.batch_execute(&sql).await {
            Ok(_) => log(&format!(
                "[Autovacuum] 目标表 {schema}.{table} autovacuum_enabled 已设置为 {flag}。"
            )),
            Err(e) => log(&format!("[Autovacuum兼容跳过] {e}")),
        }
        Ok(())
    }

    async fn try_set_unlogged_mode(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        unlogged: bool,
        log: &LogCallback,
    ) -> MigratorResult<bool> {
        let client = Self::connect(cfg, 10, "HeteroMigrator_Opt").await?;
        let mode_kw = if unlogged { "UNLOGGED" } else { "LOGGED" };
        let q_tbl = self.dialect.qualify_table(schema, table);
        match client
            .batch_execute(&format!("ALTER TABLE {q_tbl} SET {mode_kw};"))
            .await
        {
            Ok(_) => {
                log(&format!(
                    "[表模式切换] 目标表 {schema}.{table} 已成功切换为 {mode_kw} 模式。"
                ));
                Ok(true)
            }
            Err(e) => {
                let err_txt = e.to_string();
                if err_txt
                    .to_lowercase()
                    .contains("unlogged table does not support primary_replica mode")
                {
                    log("[主从高可用防爆盘] 目标库处于主从模式禁止 UNLOGGED 表，已自动安全回退为普通表模式并继续任务！");
                } else {
                    log(&format!(
                        "[表模式兼容回退] 尝试切换 {mode_kw} 失败，已自动回退为普通表模式: {err_txt}"
                    ));
                }
                Ok(false)
            }
        }
    }

    async fn analyze_table(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        log: &LogCallback,
    ) -> MigratorResult<()> {
        let client = Self::connect(cfg, 30, "HeteroMigrator_Analyze").await?;
        let q_tbl = self.dialect.qualify_table(schema, table);
        let t0 = Instant::now();
        log(&format!("[统计信息] 正在执行 ANALYZE {q_tbl};..."));
        client
            .batch_execute(&format!("ANALYZE {q_tbl};"))
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        log(&format!(
            "[统计信息] ANALYZE 执行完成，耗时 {:.2}s",
            t0.elapsed().as_secs_f64()
        ));
        Ok(())
    }
}

#[async_trait]
impl ReplicationLagProbe for PostgresConnector {
    async fn check_lag_bytes(&self, cfg: &ResolvedConnectionConfig) -> MigratorResult<u64> {
        let client = match Self::connect(cfg, 5, "HeteroMigrator_WalProbe").await {
            Ok(c) => c,
            Err(_) => return Ok(0),
        };
        if let Ok(row) = client
            .query_one(
                "SELECT COALESCE(MAX(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), 0)::bigint FROM pg_stat_replication;",
                &[],
            )
            .await
        {
            let v: i64 = row.get(0);
            return Ok(v.max(0) as u64);
        }
        if let Ok(row) = client
            .query_one(
                "SELECT COALESCE(MAX(pg_xlog_location_diff(pg_current_xlog_location(), replay_location)), 0)::bigint FROM pg_stat_replication;",
                &[],
            )
            .await
        {
            let v: i64 = row.get(0);
            return Ok(v.max(0) as u64);
        }
        Ok(0)
    }
}

#[async_trait]
impl ServerSessionRadar for PostgresConnector {
    async fn query_active_sessions(
        &self,
        cfg: &ResolvedConnectionConfig,
        include_all_active: bool,
    ) -> MigratorResult<Vec<ServerSessionRow>> {
        let client = Self::connect(cfg, 6, "DWS_PG_Radar_Probe").await?;
        let filter_sql = if include_all_active {
            ""
        } else {
            r#"
            AND (
                a.application_name LIKE 'DWS_PG%'
                OR a.application_name LIKE 'HeteroMigrator%'
                OR a.query ILIKE 'COPY %'
                OR a.query ILIKE 'INSERT INTO %'
                OR a.query ILIKE 'CREATE INDEX%'
                OR a.query ILIKE 'ALTER TABLE%'
                OR a.query ILIKE 'ANALYZE%'
            )
            "#
        };

        let modern_sql = format!(
            r#"
            SELECT a.pid::bigint,
                   COALESCE(a.usename, '') AS username,
                   COALESCE(a.application_name, '') AS app_name,
                   COALESCE(a.client_addr::text, 'local') AS client_ip,
                   COALESCE(a.state, '') AS state,
                   COALESCE(a.wait_event_type || ':' || a.wait_event, 'CPU/Running') AS wait_info,
                   COALESCE(EXTRACT(EPOCH FROM (now() - a.query_start))::bigint, 0) AS elapsed_sec,
                   COALESCE(p.command, 'SQL') AS copy_cmd,
                   COALESCE(p.tuples_processed, 0)::bigint AS server_rows,
                   COALESCE(p.bytes_processed, 0)::bigint AS server_bytes,
                   COALESCE(REGEXP_REPLACE(a.query, '\s+', ' ', 'g'), '') AS full_query
            FROM pg_stat_activity a
            LEFT JOIN pg_stat_progress_copy p ON p.pid = a.pid
            WHERE a.pid <> pg_backend_pid()
              AND a.state = 'active'
              {filter_sql}
            ORDER BY elapsed_sec DESC
            LIMIT 50;
            "#
        );

        let rows = match client.query(&modern_sql, &[]).await {
            Ok(r) => r,
            Err(_) => {
                // DWS / legacy PG fallback without `pg_stat_progress_copy`
                let legacy_sql = format!(
                    r#"
                    SELECT a.pid::bigint,
                           COALESCE(a.usename, '') AS username,
                           COALESCE(a.application_name, '') AS app_name,
                           COALESCE(a.client_addr::text, 'local') AS client_ip,
                           COALESCE(a.state, '') AS state,
                           'CPU/Running' AS wait_info,
                           COALESCE(EXTRACT(EPOCH FROM (now() - a.query_start))::bigint, 0) AS elapsed_sec,
                           'COPY/SQL' AS copy_cmd,
                           0::bigint AS server_rows,
                           0::bigint AS server_bytes,
                           COALESCE(REGEXP_REPLACE(a.query, '\s+', ' ', 'g'), '') AS full_query
                    FROM pg_stat_activity a
                    WHERE a.pid <> pg_backend_pid()
                      AND a.state = 'active'
                      {filter_sql}
                    ORDER BY elapsed_sec DESC
                    LIMIT 50;
                    "#
                );
                client.query(&legacy_sql, &[]).await.unwrap_or_default()
            }
        };

        Ok(rows
            .into_iter()
            .map(|r| ServerSessionRow {
                pid: r.get(0),
                username: r.get(1),
                app_name: r.get(2),
                client_ip: r.get(3),
                state: r.get(4),
                wait_info: r.get(5),
                elapsed_sec: r.get(6),
                copy_cmd: r.get(7),
                server_rows: r.get(8),
                server_bytes: r.get(9),
                full_query: r.get(10),
            })
            .collect())
    }

    async fn cancel_backend_pid(
        &self,
        cfg: &ResolvedConnectionConfig,
        pid: i64,
        terminate: bool,
    ) -> MigratorResult<bool> {
        let client = Self::connect(cfg, 6, "DWS_PG_Radar_Ctrl").await?;
        let fn_name = if terminate {
            "pg_terminate_backend"
        } else {
            "pg_cancel_backend"
        };
        let pid_i32 = i32::try_from(pid)
            .map_err(|_| MigratorError::Validation("PID 超出 32 位整数范围".into()))?;
        let row = client
            .query_one(&format!("SELECT {fn_name}($1);"), &[&pid_i32])
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        Ok(row.get(0))
    }
}

#[async_trait]
impl DatabaseConnector for PostgresConnector {
    fn db_kind(&self) -> DbKind {
        self.kind
    }

    fn capabilities(&self) -> DialectCapabilities {
        let is_dws = self.kind == DbKind::Dws;
        DialectCapabilities {
            db_kind: self.kind,
            display_name: match self.kind {
                DbKind::Dws => "Huawei Cloud DWS (GaussDB)".to_string(),
                DbKind::Kingbase => "KingbaseES (人大金仓)".to_string(),
                _ => "PostgreSQL".to_string(),
            },
            default_port: self.kind.default_port(),
            runtime_enabled: true,
            supports_schemas: true,
            supports_native_copy_wire: true,
            wire_family: Some(WireFamily::PgCopyCsv),
            supports_server_side_insert_select: true,
            supports_transactional_ddl: true,
            supports_unlogged_table: true,
            supports_autovacuum_toggle: true,
            supports_distribution_key: is_dws,
            supports_partition_sharding: true,
            supports_replication_lag_probe: true,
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
        let client = Self::connect(cfg, 8, "HeteroMigrator_Test").await?;
        let row = client
            .query_one("SELECT version();", &[])
            .await
            .map_err(|e| MigratorError::Database(e.to_string()))?;
        let ver: String = row.get(0);
        let ver_lower = ver.to_lowercase();
        let detected = if ver_lower.contains("gaussdb")
            || ver_lower.contains("dws")
            || ver_lower.contains("opengauss")
        {
            DbKind::Dws
        } else if ver_lower.contains("kingbase") {
            DbKind::Kingbase
        } else {
            DbKind::Pg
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
        let client = Self::connect(cfg, 8, "HeteroMigrator_Probe").await?;
        let mut cap = ServerCapacity {
            engine: self.kind,
            ..Default::default()
        };

        if let Ok(row) = client.query_one("SELECT version();", &[]).await {
            let full: String = row.get(0);
            cap.version_short = full.chars().take(75).collect();
            let vl = full.to_lowercase();
            if vl.contains("gaussdb") || vl.contains("dws") || vl.contains("opengauss") {
                cap.engine = DbKind::Dws;
            }
        }

        for guc in [
            "max_connections",
            "shared_buffers",
            "maintenance_work_mem",
            "max_worker_processes",
        ] {
            if let Ok(row) = client.query_one(&format!("SHOW {guc};"), &[]).await {
                let val: String = row.get(0);
                match guc {
                    "max_connections" => {
                        if let Ok(n) = val.trim().parse::<u32>() {
                            cap.max_connections = n;
                        }
                    }
                    "max_worker_processes" => {
                        if let Ok(n) = val.trim().parse::<u32>() {
                            cap.max_worker_processes = n;
                        }
                    }
                    "shared_buffers" => cap.shared_buffers = val.trim().to_string(),
                    "maintenance_work_mem" => cap.maintenance_work_mem = val.trim().to_string(),
                    _ => {}
                }
            }
        }

        if let Ok(row) = client
            .query_one("SELECT COUNT(*)::bigint FROM pg_stat_activity;", &[])
            .await
        {
            cap.active_connections = row.get::<_, i64>(0).max(1) as u32;
        }

        if cap.engine == DbKind::Dws {
            if let Ok(row) = client
                .query_one(
                    "SELECT COUNT(*)::bigint FROM pgxc_node WHERE node_type = 'D';",
                    &[],
                )
                .await
            {
                cap.dws_dn_count = row.get::<_, i64>(0).max(0) as u32;
            }
        }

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
        let mut client = Self::connect(cfg, 15, "HeteroMigrator_BatchRead").await?;
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(PgCancelHandle {
            token: client.cancel_token(),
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

        let select_exprs = columns
            .iter()
            .map(|c| format!("{}::text", self.dialect.quote_ident(&c.column_name)))
            .collect::<Vec<_>>()
            .join(", ");
        let q_tbl = self.dialect.qualify_table(schema, table);
        let declare_sql = format!(
            "DECLARE hm_cur NO SCROLL CURSOR FOR SELECT {select_exprs} FROM {q_tbl} WHERE {where_clause};"
        );
        let fetch_sql = format!("FETCH {} FROM hm_cur;", batch_size.clamp(256, 16384));

        let (tx, rx) = mpsc::channel(4);
        let schema_clone = Arc::clone(&batch_schema);

        tokio::spawn(async move {
            let run = async {
                let tx_db = client
                    .transaction()
                    .await
                    .map_err(|e| MigratorError::Database(e.to_string()))?;
                tx_db
                    .batch_execute(&declare_sql)
                    .await
                    .map_err(|e| MigratorError::Database(format!("声明服务端游标失败: {e}")))?;

                loop {
                    if cancel_token.is_cancelled() {
                        return Err(MigratorError::ForceAborted(
                            "用户触发了立即强行中止".into(),
                        ));
                    }
                    let rows = tokio::select! {
                        _ = cancel_token.cancelled() => {
                            return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                        }
                        r = tx_db.query(&fetch_sql, &[]) => {
                            r.map_err(|e| MigratorError::Database(e.to_string()))?
                        }
                    };
                    if rows.is_empty() {
                        break;
                    }
                    let mut out_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        let mut cells = Vec::with_capacity(schema_clone.columns.len());
                        for (i, spec) in schema_clone.columns.iter().enumerate() {
                            let val: Option<String> = row.get(i);
                            cells.push(pg_text_to_cell(val, &spec.canonical_type));
                        }
                        out_rows.push(cells);
                    }
                    let batch = CanonicalBatch::from_rows(Arc::clone(&schema_clone), out_rows);
                    if tx.send(Ok(batch)).await.is_err() {
                        break;
                    }
                }
                let _ = tx_db.batch_execute("CLOSE hm_cur;").await;
                let _ = tx_db.commit().await;
                Ok(())
            }
            .await;

            if let Err(e) = run {
                let _ = tx.send(Err(e)).await;
            }
        });

        Ok(Box::new(PgBatchReader {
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
        let mut client = Self::connect(cfg, 15, "HeteroMigrator_BatchCopyWrite").await?;
        let cancel_handle: Arc<dyn NativeCancelHandle> = Arc::new(PgCancelHandle {
            token: client.cancel_token(),
        });

        let q_tbl = self.dialect.qualify_table(schema, table);
        let q_cols = columns
            .iter()
            .map(|c| self.dialect.quote_ident(&c.column_name))
            .collect::<Vec<_>>()
            .join(", ");
        let copy_sql = format!("COPY {q_tbl} ({q_cols}) FROM STDIN WITH (FORMAT csv, NULL '\\N')");

        let (tx, mut rx) = mpsc::channel::<WriterMsg>(4);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let res: MigratorResult<TransferMetrics> =
                async {
                    let db_tx = client
                        .transaction()
                        .await
                        .map_err(|e| MigratorError::Database(e.to_string()))?;
                    let _ = db_tx
                        .simple_query("SET LOCAL synchronous_commit = off;")
                        .await;

                    let mut total_rows = 0u64;
                    let mut total_bytes = 0u64;
                    let mut should_commit = false;

                    let finish_res: MigratorResult<Option<u64>> =
                        {
                            let sink = db_tx.copy_in(&copy_sql).await.map_err(|e| {
                                MigratorError::Database(format!("异构 COPY 写入启动失败: {e}"))
                            })?;
                            futures::pin_mut!(sink);

                            let mut write_err: Option<MigratorError> = None;
                            while let Some(msg) = tokio::select! {
                                _ = cancel_token.cancelled() => Some(WriterMsg::Rollback),
                                m = rx.recv() => m,
                            } {
                                match msg {
                                    WriterMsg::CsvChunk(chunk, r) => {
                                        total_rows += r;
                                        total_bytes += chunk.len() as u64;
                                        if let Err(e) = sink.as_mut().send(chunk).await {
                                            write_err = Some(MigratorError::Database(format!(
                                                "COPY 写入失败: {e}"
                                            )));
                                            break;
                                        }
                                    }
                                    WriterMsg::Commit => {
                                        should_commit = true;
                                        break;
                                    }
                                    WriterMsg::Rollback => {
                                        should_commit = false;
                                        break;
                                    }
                                }
                            }

                            if let Some(err) = write_err {
                                Err(err)
                            } else if should_commit && !cancel_token.is_cancelled() {
                                sink.as_mut().finish().await.map(Some).map_err(|e| {
                                    MigratorError::Database(format!("COPY 完成失败: {e}"))
                                })
                            } else {
                                // Dropping sink sends CopyFail automatically
                                Ok(None)
                            }
                        };

                    match finish_res {
                        Ok(Some(inserted)) => {
                            db_tx.commit().await.map_err(|e| {
                                MigratorError::Database(format!("事务提交失败: {e}"))
                            })?;
                            Ok(TransferMetrics {
                                rows: inserted.max(total_rows),
                                bytes: total_bytes,
                            })
                        }
                        Ok(None) => {
                            let _ = db_tx.rollback().await;
                            if cancel_token.is_cancelled() {
                                Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()))
                            } else {
                                Ok(TransferMetrics::default())
                            }
                        }
                        Err(e) => {
                            let _ = db_tx.rollback().await;
                            Err(e)
                        }
                    }
                }
                .await;

            let _ = done_tx.send(res);
        });

        Ok(Box::new(PgCopyBatchWriter {
            cancel_handle,
            tx,
            done_rx,
        }))
    }

    fn raw_wire_copy(&self) -> Option<&dyn RawWireCopySupport> {
        Some(self)
    }

    fn lifecycle_hooks(&self) -> Option<&dyn TargetLifecycleHooks> {
        Some(self)
    }

    fn lag_probe(&self) -> Option<&dyn ReplicationLagProbe> {
        Some(self)
    }

    fn session_radar(&self) -> Option<&dyn ServerSessionRadar> {
        Some(self)
    }
}
