use crate::{DbKind, EnvTag};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobMode {
    DbSync,
    LocalBackup,
    LocalRestore,
}

impl JobMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::DbSync => "DB_SYNC",
            Self::LocalBackup => "LOCAL_BACKUP",
            Self::LocalRestore => "LOCAL_RESTORE",
        }
    }

    pub fn parse_loose(raw: &str) -> Self {
        match raw.trim().to_uppercase().as_str() {
            "LOCAL_BACKUP" => Self::LocalBackup,
            "LOCAL_RESTORE" => Self::LocalRestore,
            _ => Self::DbSync,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TargetPreAction {
    #[default]
    Append,
    Truncate,
    DropCreate,
}

impl TargetPreAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Append => "APPEND",
            Self::Truncate => "TRUNCATE",
            Self::DropCreate => "DROP_CREATE",
        }
    }

    pub fn parse_loose(raw: &str) -> Self {
        match raw.trim().to_uppercase().as_str() {
            "TRUNCATE" => Self::Truncate,
            "DROP_CREATE" => Self::DropCreate,
            _ => Self::Append,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ShardStatus {
    Pending,
    Running,
    Success,
    Failed,
}

impl ShardStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::Success => "SUCCESS",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse_loose(raw: &str) -> Self {
        match raw.trim().to_uppercase().as_str() {
            "RUNNING" => Self::Running,
            "SUCCESS" => Self::Success,
            "FAILED" => Self::Failed,
            _ => Self::Pending,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardParams {
    #[serde(default = "default_shard_mode")]
    pub mode: String, // "HASH_MOD" | "NUMERIC" | "TIME" | "CUSTOM" | "PARTITION"
    #[serde(default)]
    pub dist_column: String,
    #[serde(default = "default_32")]
    pub dist_shards: u32,
    #[serde(default = "default_true")]
    pub dist_include_nulls: bool,
    #[serde(default = "default_one_eq_one")]
    pub dist_base_filter: String,
    #[serde(default = "default_id")]
    pub num_column: String,
    #[serde(default = "default_50")]
    pub num_shards: u32,
    #[serde(default = "default_true")]
    pub include_nulls: bool,
    #[serde(default = "default_create_time")]
    pub time_column: String,
    #[serde(default = "default_month")]
    pub time_granularity: String,
    #[serde(default)]
    pub time_start: String,
    #[serde(default)]
    pub time_end: String,
    #[serde(default = "default_one_eq_one")]
    pub custom_where: String,
    #[serde(default)]
    pub custom_auto_dist_col: String,
    #[serde(default = "default_1")]
    pub custom_auto_shards: u32,
}

impl Default for ShardParams {
    fn default() -> Self {
        Self {
            mode: default_shard_mode(),
            dist_column: String::new(),
            dist_shards: 32,
            dist_include_nulls: true,
            dist_base_filter: default_one_eq_one(),
            num_column: default_id(),
            num_shards: 50,
            include_nulls: true,
            time_column: default_create_time(),
            time_granularity: default_month(),
            time_start: "2025-01-01 00:00:00".to_string(),
            time_end: "2025-12-31 23:59:59".to_string(),
            custom_where: default_one_eq_one(),
            custom_auto_dist_col: String::new(),
            custom_auto_shards: 1,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TuningParams {
    #[serde(default = "default_append_str")]
    pub target_pre_action: String,
    #[serde(default = "default_4")]
    pub concurrency: u32,
    #[serde(default = "default_512")]
    pub copy_chunk_kb: u32,
    #[serde(default = "default_4_0")]
    pub wal_lag_threshold_gb: f64,
    #[serde(default)]
    pub shard_sleep_sec: f64,
    #[serde(default = "default_1")]
    pub gzip_level: u32,
    /// Optional archive format: "csv_gz" | "csv" | "csv_zst"
    #[serde(default)]
    pub archive_format: Option<String>,
    #[serde(default = "default_true")]
    pub drop_and_rebuild_indexes: bool,
    #[serde(default = "default_true")]
    pub disable_autovacuum: bool,
    #[serde(default = "default_true")]
    pub prefer_server_side_sql: bool,
    #[serde(default)]
    pub try_unlogged: bool,
    #[serde(default = "default_true")]
    pub eco_anti_freeze: bool,
    /// Strip 0x00 NUL bytes from strings when writing to PG/DWS.
    #[serde(default = "default_true")]
    pub strip_nul_bytes: bool,
    /// Batch size for Tier 3 heterogeneous columnar pipeline.
    #[serde(default = "default_batch_rows")]
    pub batch_size: usize,
    /// Explicit acknowledgment for writing to PROD connections (only honored if readonly_lock is false).
    #[serde(default)]
    pub explicit_prod_write_ack: bool,
}

impl Default for TuningParams {
    fn default() -> Self {
        Self {
            target_pre_action: default_append_str(),
            concurrency: 4,
            copy_chunk_kb: 512,
            wal_lag_threshold_gb: 4.0,
            shard_sleep_sec: 0.0,
            gzip_level: 1,
            archive_format: None,
            drop_and_rebuild_indexes: true,
            disable_autovacuum: true,
            prefer_server_side_sql: true,
            try_unlogged: false,
            eco_anti_freeze: true,
            strip_nul_bytes: true,
            batch_size: 4096,
            explicit_prod_write_ack: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: String,
    pub job_type: String,
    pub source_schema: String,
    pub source_table: String,
    pub target_schema: String,
    pub target_table: String,
    pub local_dir: String,
    pub shard_mode: String,
    pub total_shards: u32,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardRecord {
    pub shard_id: u32,
    pub where_clause: String,
    pub status: String,
    pub rows_transferred: u64,
    pub bytes_transferred: u64,
    pub duration_sec: f64,
    pub error_msg: String,
    pub file_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveShardTelemetry {
    pub shard_id: u32,
    pub where_clause: String,
    pub rows: u64,
    pub bytes: u64,
    pub elapsed: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub job_id: String,
    pub is_running: bool,
    pub completed: u32,
    pub total: u32,
    pub rows_total: u64,
    pub est_total_rows: u64,
    pub bytes_total: u64,
    pub elapsed_sec: f64,
    pub pct: f64,
    pub status_text: String,
    pub last_summary: String,
    pub transfer_tier: String,
    pub active_shards: Vec<ActiveShardTelemetry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub seq: u64,
    pub text: String,
    pub level: String, // "info" | "success" | "warn" | "error" | "banner"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLogRecord {
    pub id: i64,
    pub timestamp: String,
    pub conn_id: String,
    pub conn_name: String,
    pub env_tag: EnvTag,
    pub db_kind: DbKind,
    pub action_type: String,
    pub target_object: String,
    pub status: String,
    pub duration_ms: u64,
    pub detail_json: String,
    pub error_msg: String,
}

fn default_shard_mode() -> String {
    "HASH_MOD".to_string()
}
fn default_one_eq_one() -> String {
    "1=1".to_string()
}
fn default_id() -> String {
    "id".to_string()
}
fn default_create_time() -> String {
    "create_time".to_string()
}
fn default_month() -> String {
    "按月".to_string()
}
fn default_append_str() -> String {
    "APPEND".to_string()
}
fn default_true() -> bool {
    true
}
fn default_1() -> u32 {
    1
}
fn default_4() -> u32 {
    4
}
fn default_32() -> u32 {
    32
}
fn default_50() -> u32 {
    50
}
fn default_512() -> u32 {
    512
}
fn default_4_0() -> f64 {
    4.0
}
fn default_batch_rows() -> usize {
    4096
}
