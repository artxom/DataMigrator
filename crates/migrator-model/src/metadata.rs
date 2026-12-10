use crate::{CanonicalType, ConversionSeverity, DbKind};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerCapacity {
    pub engine: DbKind,
    pub version_short: String,
    pub max_connections: u32,
    pub active_connections: u32,
    pub free_connections: u32,
    pub shared_buffers: String,
    pub maintenance_work_mem: String,
    pub max_worker_processes: u32,
    pub dws_dn_count: u32,
}

impl Default for ServerCapacity {
    fn default() -> Self {
        Self {
            engine: DbKind::Pg,
            version_short: String::new(),
            max_connections: 100,
            active_connections: 5,
            free_connections: 95,
            shared_buffers: "128MB".to_string(),
            maintenance_work_mem: "64MB".to_string(),
            max_worker_processes: 8,
            dws_dn_count: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TuningRecommendation {
    pub recommended_concurrency: u32,
    pub recommended_shards: u32,
    pub recommended_chunk_kb: u32,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableSummary {
    pub table_name: String,
    pub est_rows: u64,
    pub total_size: String,
    pub index_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMetadata {
    pub column_name: String,
    pub data_type: String,
    #[serde(default)]
    pub canonical_type: Option<CanonicalType>,
    pub not_null: bool,
    pub column_default: Option<String>,
    #[serde(default)]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConstraintMetadata {
    pub name: String,
    #[serde(rename = "type")]
    pub constraint_type: String,
    pub definition: String,
    pub drop_ddl: String,
    pub rebuild_ddl: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    pub name: String,
    pub indexdef: String,
    pub drop_ddl: String,
    pub rebuild_ddl: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexBackupPayload {
    pub schema: String,
    pub table: String,
    pub backed_up_at: String,
    pub constraints: Vec<ConstraintMetadata>,
    pub indexes: Vec<IndexMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableSchemaIR {
    pub dialect: DbKind,
    pub schema: String,
    pub table: String,
    pub columns: Vec<ColumnMetadata>,
    pub dist_key: String,
    pub pk_col: String,
    pub recommended_col: String,
    pub recommended_mode: String,
    pub constraints: Vec<ConstraintMetadata>,
    pub indexes: Vec<IndexMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMappingRow {
    pub index: usize,
    pub enabled: bool,
    pub src_col: String,
    pub src_type: String,
    pub tgt_col: String,
    pub tgt_type: String,
    pub not_null: bool,
    pub status: String,
    pub severity: ConversionSeverity,
    #[serde(default)]
    pub transform: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VisualColumnMapping {
    pub source_schema: String,
    pub source_table: String,
    pub target_schema: String,
    pub target_table: String,
    pub source_dialect: DbKind,
    pub target_dialect: DbKind,
    pub target_exists: bool,
    pub dist_key: String,
    pub pk_col: String,
    pub recommended_col: String,
    pub recommended_mode: String,
    pub mapping_rows: Vec<ColumnMappingRow>,
    pub ddl_preview: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerSessionRow {
    pub pid: i64,
    pub username: String,
    pub app_name: String,
    pub client_ip: String,
    pub state: String,
    pub wait_info: String,
    pub elapsed_sec: i64,
    pub copy_cmd: String,
    pub server_rows: i64,
    pub server_bytes: i64,
    pub full_query: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaDiffItem {
    pub column_name: String,
    pub diff_kind: String, // "SOURCE_ONLY" | "TARGET_ONLY" | "TYPE_MISMATCH" | "NULLABLE_MISMATCH" | "MATCHED"
    pub source_type: Option<String>,
    pub target_type: Option<String>,
    pub suggested_sql: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaDiffReport {
    pub source_table: String,
    pub target_table: String,
    pub items: Vec<SchemaDiffItem>,
    pub alter_script: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationMetric {
    pub metric_name: String,
    pub source_value: String,
    pub target_value: String,
    pub diff_value: String,
    pub matched: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub source_table: String,
    pub target_table: String,
    pub where_filter: String,
    pub all_matched: bool,
    pub metrics: Vec<ReconciliationMetric>,
    pub duration_ms: u64,
}
