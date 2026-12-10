//! Core Service Provider Interface (SPI) traits enabling pluggable heterogeneous
//! database connectors, capability negotiation, and multi-tier data transport.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::NaiveDateTime;
use migrator_model::{
    BatchSchema, CanonicalBatch, ColumnMetadata, DbKind, EnvTag, IndexBackupPayload, MigratorError,
    MigratorResult, ResolvedConnectionConfig, ServerCapacity, ServerSessionRow, TableSchemaIR,
    TableSummary, TargetPreAction,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub type LogCallback = Arc<dyn Fn(&str) + Send + Sync>;

/// Wire format family for Tier 2 zero-parse byte pass-through.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WireFamily {
    PgCopyCsv,
}

/// Capability bitmap exposed by each database connector for dynamic UI & transfer planning.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DialectCapabilities {
    pub db_kind: DbKind,
    pub display_name: String,
    pub default_port: u16,
    pub runtime_enabled: bool,
    pub supports_schemas: bool,
    pub supports_native_copy_wire: bool,
    pub wire_family: Option<WireFamily>,
    pub supports_server_side_insert_select: bool,
    pub supports_transactional_ddl: bool,
    pub supports_unlogged_table: bool,
    pub supports_autovacuum_toggle: bool,
    pub supports_distribution_key: bool,
    pub supports_partition_sharding: bool,
    pub supports_replication_lag_probe: bool,
    pub supports_session_radar: bool,
    pub supports_out_of_band_cancel: bool,
    pub supports_index_lifecycle: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionTestResult {
    pub version: String,
    pub detected_type: DbKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetTableDdlSpec {
    pub schema: String,
    pub table: String,
    pub columns: Vec<ColumnMetadata>,
    pub dist_key_hint: Option<String>,
    pub pk_columns: Vec<String>,
    pub orientation: Option<String>, // e.g., DWS "ROW" | "COLUMN"
}

#[derive(Debug, Clone, Default)]
pub struct TransferMetrics {
    pub rows: u64,
    pub bytes: u64,
}

/// Guard enforcing enterprise banking read-only / PROD write protection at the kernel boundary.
pub fn enforce_write_guard(
    cfg: &ResolvedConnectionConfig,
    operation: &str,
    explicit_prod_ack: bool,
) -> MigratorResult<()> {
    if cfg.readonly_lock {
        return Err(MigratorError::ReadOnlyGuardBlocked {
            conn_name: cfg.name.clone(),
            env: cfg.env_tag.as_str().to_string(),
            operation: operation.to_string(),
        });
    }
    if cfg.env_tag == EnvTag::Prod && !explicit_prod_ack {
        return Err(MigratorError::ReadOnlyGuardBlocked {
            conn_name: cfg.name.clone(),
            env: cfg.env_tag.as_str().to_string(),
            operation: format!("{operation} (PROD 环境需显式二次授权)"),
        });
    }
    Ok(())
}

/// Out-of-band server-side query cancellation handle (PG PQcancel / MySQL KILL QUERY / etc.).
#[async_trait]
pub trait NativeCancelHandle: Send + Sync {
    async fn cancel(&self) -> MigratorResult<()>;
}

/// SQL dialect abstraction (quoting, sharding predicates, DDL rendering).
pub trait SqlDialect: Send + Sync {
    fn db_kind(&self) -> DbKind;
    fn quote_ident(&self, ident: &str) -> String;
    fn qualify_table(&self, schema: &str, table: &str) -> String {
        if schema.trim().is_empty() {
            self.quote_ident(table)
        } else {
            format!("{}.{}", self.quote_ident(schema), self.quote_ident(table))
        }
    }
    fn hidden_system_columns(&self) -> &'static [&'static str];
    fn hash_mod_predicate(&self, col_quoted: &str, num_shards: u32, remainder: u32) -> String;
    fn time_range_predicate(
        &self,
        col_quoted: &str,
        start: &NaiveDateTime,
        end: &NaiveDateTime,
    ) -> String;
    fn numeric_range_predicate(&self, col_quoted: &str, start: i128, end: i128) -> String {
        format!("{col_quoted} >= {start} AND {col_quoted} < {end}")
    }
    fn generate_create_table_ddl(&self, spec: &TargetTableDdlSpec) -> Vec<String>;
}

/// Fast metadata introspection (strictly forbids full-table COUNT(*) for browsing).
#[async_trait]
pub trait MetadataInspector: Send + Sync {
    async fn list_schemas(&self, cfg: &ResolvedConnectionConfig) -> MigratorResult<Vec<String>>;
    async fn list_tables_fast(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
    ) -> MigratorResult<Vec<TableSummary>>;
    async fn table_exists(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<bool>;
    async fn get_table_estimated_rows(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<u64>;
    async fn inspect_table_schema(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<TableSchemaIR>;
    async fn query_numeric_bounds(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        column: &str,
    ) -> MigratorResult<Option<(i128, i128)>>;
    /// Query aggregate reconciliation stats (`COUNT(1)` and `SUM/MIN/MAX` for requested numeric columns).
    async fn query_reconciliation_stats(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        where_filter: &str,
        sum_columns: &[String],
    ) -> MigratorResult<HashMap<String, String>>;
}

/// Tier 3 heterogeneous reader yielding columnar batches.
#[async_trait]
pub trait ShardBatchReader: Send {
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>> {
        None
    }
    fn schema(&self) -> Arc<BatchSchema>;
    async fn next_batch(&mut self) -> MigratorResult<Option<CanonicalBatch>>;
    async fn close(self: Box<Self>) -> MigratorResult<()>;
}

/// Tier 3 heterogeneous writer consuming columnar batches transactionally.
#[async_trait]
pub trait ShardBatchWriter: Send {
    fn cancel_handle(&self) -> Option<Arc<dyn NativeCancelHandle>> {
        None
    }
    async fn write_batch(&mut self, batch: CanonicalBatch) -> MigratorResult<TransferMetrics>;
    async fn commit(self: Box<Self>) -> MigratorResult<TransferMetrics>;
    async fn rollback(self: Box<Self>) -> MigratorResult<()>;
}

/// Tier 2 zero-parse raw byte stream support (e.g., PG/DWS COPY TO STDOUT <-> COPY FROM STDIN).
#[async_trait]
pub trait RawWireCopySupport: Send + Sync {
    fn wire_family(&self) -> WireFamily;

    #[allow(clippy::too_many_arguments)]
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
    ) -> MigratorResult<TransferMetrics>;

    #[allow(clippy::too_many_arguments)]
    async fn stream_copy_in(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[String],
        rx: mpsc::Receiver<Bytes>,
        cancel_token: CancellationToken,
        on_cancel_handle: Box<dyn FnOnce(Arc<dyn NativeCancelHandle>) + Send>,
    ) -> MigratorResult<TransferMetrics>;

    /// Tier 1: Same-instance server-side `INSERT INTO ... SELECT` direct execution.
    #[allow(clippy::too_many_arguments)]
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
    ) -> MigratorResult<u64>;
}

/// Target table lifecycle hooks (DDL creation, pre-action, index backup/drop/rebuild, autovacuum, UNLOGGED, ANALYZE).
#[async_trait]
pub trait TargetLifecycleHooks: Send + Sync {
    async fn ensure_schema_and_create_table(
        &self,
        cfg: &ResolvedConnectionConfig,
        spec: &TargetTableDdlSpec,
        log: &LogCallback,
    ) -> MigratorResult<()>;

    async fn execute_pre_action(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        action: TargetPreAction,
        log: &LogCallback,
    ) -> MigratorResult<()>;

    async fn fetch_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
    ) -> MigratorResult<IndexBackupPayload>;

    async fn drop_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        log: &LogCallback,
    ) -> MigratorResult<()>;

    async fn rebuild_indexes_and_constraints(
        &self,
        cfg: &ResolvedConnectionConfig,
        payload: &IndexBackupPayload,
        run_analyze: bool,
        log: &LogCallback,
    ) -> MigratorResult<()>;

    async fn set_autovacuum(
        &self,
        _cfg: &ResolvedConnectionConfig,
        _schema: &str,
        _table: &str,
        _enabled: bool,
        _log: &LogCallback,
    ) -> MigratorResult<()> {
        Ok(())
    }

    async fn try_set_unlogged_mode(
        &self,
        _cfg: &ResolvedConnectionConfig,
        _schema: &str,
        _table: &str,
        _unlogged: bool,
        _log: &LogCallback,
    ) -> MigratorResult<bool> {
        Ok(false)
    }

    async fn analyze_table(
        &self,
        _cfg: &ResolvedConnectionConfig,
        _schema: &str,
        _table: &str,
        _log: &LogCallback,
    ) -> MigratorResult<()> {
        Ok(())
    }
}

/// Replication / WAL lag probe for backpressure throttling.
#[async_trait]
pub trait ReplicationLagProbe: Send + Sync {
    async fn check_lag_bytes(&self, cfg: &ResolvedConnectionConfig) -> MigratorResult<u64>;
}

/// Server-side session radar (`pg_stat_activity` / `PROCESSLIST` / etc.) and cancel/kill controls.
#[async_trait]
pub trait ServerSessionRadar: Send + Sync {
    async fn query_active_sessions(
        &self,
        cfg: &ResolvedConnectionConfig,
        include_all_active: bool,
    ) -> MigratorResult<Vec<ServerSessionRow>>;

    async fn cancel_backend_pid(
        &self,
        cfg: &ResolvedConnectionConfig,
        pid: i64,
        terminate: bool,
    ) -> MigratorResult<bool>;
}

/// Top-level pluggable Database Connector registered per `DbKind`.
#[async_trait]
pub trait DatabaseConnector: Send + Sync {
    fn db_kind(&self) -> DbKind;
    fn capabilities(&self) -> DialectCapabilities;
    fn dialect(&self) -> &dyn SqlDialect;
    fn inspector(&self) -> &dyn MetadataInspector;

    async fn test_connection(
        &self,
        cfg: &ResolvedConnectionConfig,
    ) -> MigratorResult<ConnectionTestResult>;

    async fn probe_capacity(
        &self,
        cfg: &ResolvedConnectionConfig,
    ) -> MigratorResult<ServerCapacity>;

    #[allow(clippy::too_many_arguments)]
    async fn open_batch_reader(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[ColumnMetadata],
        where_clause: &str,
        batch_size: usize,
        cancel_token: CancellationToken,
    ) -> MigratorResult<Box<dyn ShardBatchReader>>;

    #[allow(clippy::too_many_arguments)]
    async fn open_batch_writer(
        &self,
        cfg: &ResolvedConnectionConfig,
        schema: &str,
        table: &str,
        columns: &[ColumnMetadata],
        cancel_token: CancellationToken,
    ) -> MigratorResult<Box<dyn ShardBatchWriter>>;

    fn raw_wire_copy(&self) -> Option<&dyn RawWireCopySupport> {
        None
    }

    fn lifecycle_hooks(&self) -> Option<&dyn TargetLifecycleHooks> {
        None
    }

    fn lag_probe(&self) -> Option<&dyn ReplicationLagProbe> {
        None
    }

    fn session_radar(&self) -> Option<&dyn ServerSessionRadar> {
        None
    }
}

/// Registry holding all runtime-enabled heterogeneous connectors.
#[derive(Default)]
pub struct ConnectorRegistry {
    connectors: HashMap<DbKind, Arc<dyn DatabaseConnector>>,
}

impl ConnectorRegistry {
    pub fn new() -> Self {
        Self {
            connectors: HashMap::new(),
        }
    }

    pub fn register(&mut self, connector: Arc<dyn DatabaseConnector>) {
        self.connectors.insert(connector.db_kind(), connector);
    }

    pub fn get(&self, kind: DbKind) -> MigratorResult<Arc<dyn DatabaseConnector>> {
        self.connectors.get(&kind).cloned().ok_or_else(|| {
            MigratorError::Unsupported(format!("未注册数据库驱动连接器: {:?}", kind))
        })
    }

    pub fn list_capabilities(&self) -> Vec<DialectCapabilities> {
        let mut caps: Vec<DialectCapabilities> =
            self.connectors.values().map(|c| c.capabilities()).collect();
        caps.sort_by_key(|c| c.db_kind.as_str());
        caps
    }
}
