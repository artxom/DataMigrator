//! Application state, background async Tokio dispatchers, and event channel
//! directly bound to the in-process Rust `MigrationOrchestrator` (zero HTTP/JSON overhead).

use crate::theme::ThemePalette;
use connector_local_file::validate_local_dir;
use migrator_model::{
    AuditLogRecord, ColumnMappingRow, ColumnMappingSpec, ColumnTransform, ConnectionRef,
    ConnectionSummary, DbKind, EnvTag, JobMode, LogEntry, ReconciliationReport,
    SaveConnectionRequest, SchemaDiffReport, ServerCapacity, ServerSessionRow, ShardParams,
    ShardRecord, TableSummary, TelemetrySnapshot, TuningParams, TuningRecommendation,
    VisualColumnMapping,
};
use migrator_orchestrator::MigrationOrchestrator;
use migrator_spi::{enforce_write_guard, ConnectorRegistry, DialectCapabilities};
use migrator_store::StateStore;
use migrator_type_system::{build_visual_mapping, compute_schema_diff};
use serde_json::json;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceTab {
    Workbench,
    Monitor,
    ReconDiff,
    Radar,
    Audit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToastKind {
    Info,
    Success,
    Warn,
    Error,
}

#[derive(Debug, Clone)]
pub struct ToastItem {
    pub kind: ToastKind,
    pub message: String,
    pub created_at: Instant,
}

#[derive(Debug, Clone)]
pub struct ConnectionFormState {
    pub open: bool,
    pub id: String,
    pub name: String,
    pub db_type: DbKind,
    pub env_tag: EnvTag,
    pub readonly_lock: bool,
    pub host: String,
    pub port_str: String,
    pub dbname: String,
    pub schema: String,
    pub user: String,
    pub password: String,
    pub has_password: bool,
    pub testing: bool,
    pub test_feedback: Option<(bool, String)>,
}

impl Default for ConnectionFormState {
    fn default() -> Self {
        Self {
            open: false,
            id: String::new(),
            name: String::new(),
            db_type: DbKind::Pg,
            env_tag: EnvTag::Dev,
            readonly_lock: false,
            host: "127.0.0.1".to_string(),
            port_str: "5432".to_string(),
            dbname: "postgres".to_string(),
            schema: "public".to_string(),
            user: "postgres".to_string(),
            password: String::new(),
            has_password: false,
            testing: false,
            test_feedback: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum PendingConfirm {
    DeleteConnection { id: String, name: String },
    StartHighRiskJob { description: String },
    RadarKillPid { conn_id: String, pid: i64 },
}

#[derive(Debug, Clone, Default)]
pub struct SqlPreviewModal {
    pub open: bool,
    pub title: String,
    pub meta: String,
    pub content: String,
}

pub enum AsyncEvent {
    Toast(ToastKind, String),
    ConnectionTested {
        ok: bool,
        message: String,
        schemas: Vec<String>,
    },
    ExplorerSchemasLoaded {
        conn_id: String,
        schemas: Vec<String>,
    },
    ExplorerTablesLoaded {
        schema: String,
        tables: Vec<TableSummary>,
        duration_ms: f64,
    },
    PairProbed {
        src_cap: ServerCapacity,
        tgt_cap: ServerCapacity,
        rec: TuningRecommendation,
    },
    ColumnMappingLoaded(VisualColumnMapping),
    ShardsPreviewed {
        clauses: Vec<String>,
    },
    ReconCompleted(ReconciliationReport),
    SchemaDiffCompleted(SchemaDiffReport),
    RadarLoaded {
        rows: Vec<ServerSessionRow>,
        wal_lag_bytes: u64,
        endpoint_label: String,
    },
    AuditLogsLoaded(Vec<AuditLogRecord>),
    JobFinished(Result<String, String>),
}

pub struct DesktopApp {
    pub rt: Arc<tokio::runtime::Runtime>,
    pub store: Arc<StateStore>,
    pub registry: Arc<ConnectorRegistry>,
    pub orchestrator: Arc<MigrationOrchestrator>,
    pub tx: mpsc::UnboundedSender<AsyncEvent>,
    pub rx: mpsc::UnboundedReceiver<AsyncEvent>,

    // UI Shell & Theme
    pub dark_mode: bool,
    pub active_tab: WorkspaceTab,
    pub cpu_count: usize,
    pub data_dir_label: String,
    pub toasts: Vec<ToastItem>,

    // Connections & Explorer
    pub dialects: Vec<DialectCapabilities>,
    pub connections: Vec<ConnectionSummary>,
    pub explorer_conn_id: String,
    pub explorer_schemas: Vec<String>,
    pub explorer_schema: String,
    pub explorer_tables: Vec<TableSummary>,
    pub explorer_search: String,
    pub explorer_loading: bool,
    pub explorer_last_ms: Option<f64>,

    // Tab 1: Job Configuration
    pub job_mode: JobMode,
    pub src_conn_id: String,
    pub src_schema: String,
    pub src_table: String,
    pub tgt_conn_id: String,
    pub tgt_schema: String,
    pub tgt_table: String,
    pub local_dir: String,
    pub shard_params: ShardParams,
    pub tuning: TuningParams,
    pub archive_format_choice: String,
    pub retry_failed_only: bool,
    pub force_new_job: bool,

    // Column Mapping & DDL
    pub mapping_rows: Vec<ColumnMappingRow>,
    pub mapping_summary: String,
    pub recommended_key_badge: String,
    pub ddl_preview: String,
    pub mapping_loading: bool,

    // Tab 2: Live Telemetry & Logs
    pub telemetry: TelemetrySnapshot,
    pub speed_history: VecDeque<f32>,
    pub last_speed_sample: Instant,
    pub all_shards: Vec<ShardRecord>,
    pub last_shards_version: u64,
    pub shard_filter: String,
    pub logs: Vec<LogEntry>,
    pub log_seq: u64,
    pub log_filter: String,
    pub log_auto_scroll: bool,
    pub was_running: bool,

    // Tab 3: Reconciliation & Schema Diff
    pub recon_where: String,
    pub recon_sum_cols: String,
    pub recon_running: bool,
    pub recon_report: Option<ReconciliationReport>,
    pub diff_running: bool,
    pub diff_report: Option<SchemaDiffReport>,

    // Tab 4: Server Session Radar
    pub radar_conn_id: String,
    pub radar_include_all: bool,
    pub radar_auto_refresh: bool,
    pub radar_last_refresh: Instant,
    pub radar_loading: bool,
    pub radar_endpoint_label: String,
    pub radar_wal_lag_bytes: u64,
    pub radar_rows: Vec<ServerSessionRow>,
    pub radar_selected_idx: Option<usize>,

    // Tab 5: Audit Logs
    pub audit_logs: Vec<AuditLogRecord>,
    pub audit_loading: bool,

    // Modals
    pub conn_form: ConnectionFormState,
    pub sql_preview: SqlPreviewModal,
    pub pending_confirm: Option<PendingConfirm>,
}

impl DesktopApp {
    pub fn new(
        rt: Arc<tokio::runtime::Runtime>,
        store: Arc<StateStore>,
        registry: Arc<ConnectorRegistry>,
        default_backup_dir: PathBuf,
        cjk_font_loaded: Option<PathBuf>,
    ) -> Self {
        let orchestrator = MigrationOrchestrator::new(Arc::clone(&store), Arc::clone(&registry));
        orchestrator.log(
            "Hetero DB Migrator (Rust 原生桌面版) 已就绪 — 零 WebView2、零本地端口、直接内存驱动多核引擎。",
        );
        if let Some(ref fp) = cjk_font_loaded {
            orchestrator.log(&format!("[字体] 已加载本机中文字体: {}", fp.display()));
        }

        let (tx, rx) = mpsc::unbounded_channel();
        let dialects = registry.list_capabilities();
        let connections = store.list_connections().unwrap_or_default();
        let first_conn_id = connections
            .first()
            .map(|c| c.id.clone())
            .unwrap_or_default();
        let second_conn_id = connections
            .get(1)
            .map(|c| c.id.clone())
            .unwrap_or_else(|| first_conn_id.clone());

        let telemetry = orchestrator.get_telemetry_snapshot();
        let (log_seq, logs) = orchestrator.get_logs_since(0);
        let (_, all_shards) = store.get_latest_job_shards().unwrap_or((None, Vec::new()));
        let last_shards_version = orchestrator.shards_version();
        let audit_logs = store.list_audit_logs(150).unwrap_or_default();
        let data_dir_label = store.app_dir().to_string_lossy().to_string();

        Self {
            rt,
            store,
            registry,
            orchestrator,
            tx,
            rx,
            dark_mode: false,
            active_tab: WorkspaceTab::Workbench,
            cpu_count: num_cpus::get().max(2),
            data_dir_label,
            toasts: Vec::new(),
            dialects,
            connections,
            explorer_conn_id: first_conn_id.clone(),
            explorer_schemas: vec!["public".to_string()],
            explorer_schema: "public".to_string(),
            explorer_tables: Vec::new(),
            explorer_search: String::new(),
            explorer_loading: false,
            explorer_last_ms: None,
            job_mode: JobMode::DbSync,
            src_conn_id: first_conn_id.clone(),
            src_schema: "public".to_string(),
            src_table: String::new(),
            tgt_conn_id: second_conn_id,
            tgt_schema: "public".to_string(),
            tgt_table: String::new(),
            local_dir: default_backup_dir.to_string_lossy().to_string(),
            shard_params: ShardParams::default(),
            tuning: TuningParams::default(),
            archive_format_choice: "csv_zst".to_string(),
            retry_failed_only: false,
            force_new_job: false,
            mapping_rows: Vec::new(),
            mapping_summary: "未加载表字段".to_string(),
            recommended_key_badge: String::new(),
            ddl_preview: String::new(),
            mapping_loading: false,
            telemetry,
            speed_history: VecDeque::with_capacity(90),
            last_speed_sample: Instant::now(),
            all_shards,
            last_shards_version,
            shard_filter: "ALL".to_string(),
            logs,
            log_seq,
            log_filter: String::new(),
            log_auto_scroll: true,
            was_running: false,
            recon_where: "1=1".to_string(),
            recon_sum_cols: String::new(),
            recon_running: false,
            recon_report: None,
            diff_running: false,
            diff_report: None,
            radar_conn_id: first_conn_id,
            radar_include_all: false,
            radar_auto_refresh: false,
            radar_last_refresh: Instant::now(),
            radar_loading: false,
            radar_endpoint_label: String::new(),
            radar_wal_lag_bytes: 0,
            radar_rows: Vec::new(),
            radar_selected_idx: None,
            audit_logs,
            audit_loading: false,
            conn_form: ConnectionFormState::default(),
            sql_preview: SqlPreviewModal::default(),
            pending_confirm: None,
        }
    }

    pub fn palette(&self) -> ThemePalette {
        if self.dark_mode {
            ThemePalette::dark()
        } else {
            ThemePalette::light()
        }
    }

    pub fn push_toast(&mut self, kind: ToastKind, msg: impl Into<String>) {
        self.toasts.push(ToastItem {
            kind,
            message: msg.into(),
            created_at: Instant::now(),
        });
        if self.toasts.len() > 5 {
            self.toasts.remove(0);
        }
    }

    pub fn conn_by_id(&self, id: &str) -> Option<&ConnectionSummary> {
        self.connections.iter().find(|c| c.id == id)
    }

    pub fn refresh_connections(&mut self) {
        self.connections = self.store.list_connections().unwrap_or_default();
        let ids: Vec<String> = self.connections.iter().map(|c| c.id.clone()).collect();
        if !ids.contains(&self.explorer_conn_id) {
            self.explorer_conn_id = ids.first().cloned().unwrap_or_default();
        }
        if !ids.contains(&self.src_conn_id) {
            self.src_conn_id = ids.first().cloned().unwrap_or_default();
        }
        if !ids.contains(&self.tgt_conn_id) {
            self.tgt_conn_id = ids.get(1).or(ids.first()).cloned().unwrap_or_default();
        }
        if !ids.contains(&self.radar_conn_id) {
            self.radar_conn_id = ids.first().cloned().unwrap_or_default();
        }
    }

    pub fn poll_runtime_and_events(&mut self, ctx: &eframe::egui::Context) {
        // 1. Prune expired toasts (> 5s)
        let now = Instant::now();
        self.toasts
            .retain(|t| now.duration_since(t.created_at).as_secs_f32() < 5.5);

        // 2. Drain background async events
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                AsyncEvent::Toast(kind, msg) => self.push_toast(kind, msg),
                AsyncEvent::ConnectionTested {
                    ok,
                    message,
                    schemas,
                } => {
                    self.conn_form.testing = false;
                    self.conn_form.test_feedback = Some((ok, message));
                    if ok && !schemas.is_empty() && self.conn_form.schema.trim().is_empty() {
                        self.conn_form.schema = schemas[0].clone();
                    }
                }
                AsyncEvent::ExplorerSchemasLoaded { conn_id, schemas } => {
                    if conn_id == self.explorer_conn_id {
                        self.explorer_schemas = if schemas.is_empty() {
                            vec!["public".to_string()]
                        } else {
                            schemas
                        };
                        if !self.explorer_schemas.contains(&self.explorer_schema) {
                            self.explorer_schema = self.explorer_schemas[0].clone();
                        }
                        self.spawn_load_explorer_tables(ctx);
                    }
                }
                AsyncEvent::ExplorerTablesLoaded {
                    schema,
                    tables,
                    duration_ms,
                } => {
                    self.explorer_loading = false;
                    self.explorer_schema = schema;
                    self.explorer_tables = tables;
                    self.explorer_last_ms = Some(duration_ms);
                }
                AsyncEvent::PairProbed {
                    src_cap,
                    tgt_cap,
                    rec,
                } => {
                    self.tuning.concurrency = rec.recommended_concurrency;
                    self.shard_params.dist_shards = rec.recommended_shards;
                    self.tuning.copy_chunk_kb = rec.recommended_chunk_kb;
                    self.push_toast(
                        ToastKind::Success,
                        format!(
                            "容量评估完成：推荐并发={}、分片={}、块={}KB（源空闲 {}/{}，目标空闲 {}/{}）",
                            rec.recommended_concurrency,
                            rec.recommended_shards,
                            rec.recommended_chunk_kb,
                            src_cap.free_connections,
                            src_cap.max_connections,
                            tgt_cap.free_connections,
                            tgt_cap.max_connections
                        ),
                    );
                }
                AsyncEvent::ColumnMappingLoaded(mapping) => {
                    self.mapping_loading = false;
                    self.ddl_preview = mapping.ddl_preview.clone();
                    self.mapping_summary = format!(
                        "{} 列 · {} -> {} · 目标表{}",
                        mapping.mapping_rows.len(),
                        mapping.source_dialect.as_str(),
                        mapping.target_dialect.as_str(),
                        if mapping.target_exists {
                            "已存在"
                        } else {
                            "将自动创建"
                        }
                    );
                    if !mapping.recommended_col.is_empty() {
                        self.recommended_key_badge = format!(
                            "推荐键: {} ({})",
                            mapping.recommended_col, mapping.recommended_mode
                        );
                        if self.shard_params.dist_column.trim().is_empty() {
                            self.shard_params.dist_column = mapping.recommended_col.clone();
                        }
                    } else {
                        self.recommended_key_badge.clear();
                    }
                    self.mapping_rows = mapping.mapping_rows;
                    self.push_toast(ToastKind::Success, "字段映射与 DDL 预览已加载");
                }
                AsyncEvent::ShardsPreviewed { clauses } => {
                    let text = clauses
                        .iter()
                        .enumerate()
                        .map(|(i, c)| format!("-- Shard #{:03}\nWHERE {c};", i + 1))
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    self.sql_preview = SqlPreviewModal {
                        open: true,
                        title: "智能分片 SQL 预览".to_string(),
                        meta: format!("共 {} 个分片 ({})", clauses.len(), self.shard_params.mode),
                        content: text,
                    };
                }
                AsyncEvent::ReconCompleted(rep) => {
                    self.recon_running = false;
                    let ok = rep.all_matched;
                    self.recon_report = Some(rep);
                    self.push_toast(
                        if ok {
                            ToastKind::Success
                        } else {
                            ToastKind::Warn
                        },
                        if ok {
                            "跨库数据轧差完全一致"
                        } else {
                            "跨库轧差发现差异，请检查下方明细"
                        },
                    );
                }
                AsyncEvent::SchemaDiffCompleted(rep) => {
                    self.diff_running = false;
                    self.diff_report = Some(rep);
                    self.push_toast(ToastKind::Success, "跨库表结构比对已完成");
                }
                AsyncEvent::RadarLoaded {
                    rows,
                    wal_lag_bytes,
                    endpoint_label,
                } => {
                    self.radar_loading = false;
                    self.radar_rows = rows;
                    self.radar_wal_lag_bytes = wal_lag_bytes;
                    self.radar_endpoint_label = endpoint_label;
                    if let Some(idx) = self.radar_selected_idx {
                        if idx >= self.radar_rows.len() {
                            self.radar_selected_idx = None;
                        }
                    }
                }
                AsyncEvent::AuditLogsLoaded(rows) => {
                    self.audit_loading = false;
                    self.audit_logs = rows;
                }
                AsyncEvent::JobFinished(res) => {
                    match res {
                        Ok(summary) => self.push_toast(ToastKind::Success, summary),
                        Err(e) => self.push_toast(ToastKind::Error, format!("作业终止/失败: {e}")),
                    }
                    self.spawn_refresh_audit_logs(ctx);
                }
            }
        }

        // 3. Direct zero-copy memory read of live telemetry, logs, and shard updates
        self.telemetry = self.orchestrator.get_telemetry_snapshot();
        let (new_seq, new_logs) = self.orchestrator.get_logs_since(self.log_seq);
        if !new_logs.is_empty() {
            self.log_seq = new_seq;
            self.logs.extend(new_logs);
            if self.logs.len() > 2500 {
                let drop_n = self.logs.len() - 2000;
                self.logs.drain(0..drop_n);
            }
        }

        let cur_ver = self.orchestrator.shards_version();
        if cur_ver != self.last_shards_version {
            self.last_shards_version = cur_ver;
            self.all_shards = if !self.telemetry.job_id.is_empty() {
                self.store
                    .get_job_shards(&self.telemetry.job_id)
                    .unwrap_or_default()
            } else {
                self.store
                    .get_latest_job_shards()
                    .map(|(_, s)| s)
                    .unwrap_or_default()
            };
        }

        // Sample live throughput sparkline every ~0.5s while running
        if self.telemetry.is_running && self.last_speed_sample.elapsed().as_millis() >= 500 {
            self.last_speed_sample = Instant::now();
            let mbps = if self.telemetry.elapsed_sec > 0.05 {
                (self.telemetry.bytes_total as f64 / (1024.0 * 1024.0) / self.telemetry.elapsed_sec)
                    as f32
            } else {
                0.0
            };
            if self.speed_history.len() >= 90 {
                self.speed_history.pop_front();
            }
            self.speed_history.push_back(mbps);
        }

        if self.was_running && !self.telemetry.is_running {
            self.spawn_refresh_audit_logs(ctx);
        }
        self.was_running = self.telemetry.is_running;

        // Auto-refresh server radar every 3s when active & enabled
        if self.active_tab == WorkspaceTab::Radar
            && self.radar_auto_refresh
            && !self.radar_loading
            && self.radar_last_refresh.elapsed().as_secs() >= 3
        {
            self.radar_last_refresh = Instant::now();
            self.spawn_refresh_radar(ctx);
        }

        // Schedule smooth periodic repaint while running or toasts visible
        if self.telemetry.is_running {
            ctx.request_repaint_after(std::time::Duration::from_millis(200));
        } else if !self.toasts.is_empty()
            || (self.active_tab == WorkspaceTab::Radar && self.radar_auto_refresh)
        {
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }
    }

    // =========================================================================
    // Async Task Dispatchers
    // =========================================================================

    pub fn open_conn_modal(&mut self, edit: Option<&ConnectionSummary>) {
        if let Some(c) = edit {
            self.conn_form = ConnectionFormState {
                open: true,
                id: c.id.clone(),
                name: c.name.clone(),
                db_type: c.db_type,
                env_tag: c.env_tag,
                readonly_lock: c.readonly_lock,
                host: c.host.clone(),
                port_str: c.port.to_string(),
                dbname: c.dbname.clone(),
                schema: c.schema.clone(),
                user: c.user.clone(),
                password: String::new(),
                has_password: c.has_password,
                testing: false,
                test_feedback: None,
            };
        } else {
            self.conn_form = ConnectionFormState {
                open: true,
                ..Default::default()
            };
        }
    }

    fn conn_form_to_ref(&self) -> ConnectionRef {
        ConnectionRef {
            conn_id: if self.conn_form.id.is_empty() {
                None
            } else {
                Some(self.conn_form.id.clone())
            },
            id: None,
            name: Some(self.conn_form.name.trim().to_string()),
            db_type: Some(self.conn_form.db_type.as_str().to_string()),
            env_tag: Some(self.conn_form.env_tag.as_str().to_string()),
            readonly_lock: Some(self.conn_form.readonly_lock),
            host: Some(self.conn_form.host.trim().to_string()),
            port: Some(self.conn_form.port_str.trim().parse::<u16>().unwrap_or(0)),
            dbname: Some(self.conn_form.dbname.trim().to_string()),
            user: Some(self.conn_form.user.trim().to_string()),
            password: if self.conn_form.password.is_empty() {
                None
            } else {
                Some(self.conn_form.password.clone())
            },
            schema: Some(self.conn_form.schema.trim().to_string()),
            options: None,
        }
    }

    pub fn save_conn_from_modal(&mut self) {
        let req = SaveConnectionRequest {
            id: self.conn_form.id.clone(),
            name: self.conn_form.name.trim().to_string(),
            db_type: Some(self.conn_form.db_type.as_str().to_string()),
            env_tag: Some(self.conn_form.env_tag.as_str().to_string()),
            readonly_lock: Some(self.conn_form.readonly_lock),
            host: self.conn_form.host.trim().to_string(),
            port: Some(self.conn_form.port_str.trim().parse::<u16>().unwrap_or(0)),
            dbname: self.conn_form.dbname.trim().to_string(),
            user: self.conn_form.user.trim().to_string(),
            password: if self.conn_form.password.is_empty() {
                None
            } else {
                Some(self.conn_form.password.clone())
            },
            clear_password: false,
            schema: Some(self.conn_form.schema.trim().to_string()),
            schema_name: None,
            options: None,
        };
        match self.store.save_connection(&req) {
            Ok(_) => {
                self.refresh_connections();
                self.conn_form.open = false;
                self.push_toast(ToastKind::Success, "数据库连接已安全加密保存");
            }
            Err(e) => {
                self.push_toast(ToastKind::Error, format!("保存连接失败: {e}"));
            }
        }
    }

    pub fn spawn_test_conn_modal(&mut self, ctx: &eframe::egui::Context) {
        self.conn_form.testing = true;
        self.conn_form.test_feedback = None;
        let conn_ref = self.conn_form_to_ref();
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<(String, Vec<String>), String> = async {
                let cfg = store
                    .resolve_connection_ref(&conn_ref)
                    .map_err(|e| e.to_string())?;
                let conn = reg.get(cfg.db_type).map_err(|e| e.to_string())?;
                let test = conn
                    .test_connection(&cfg)
                    .await
                    .map_err(|e| e.to_string())?;
                let schemas = conn
                    .inspector()
                    .list_schemas(&cfg)
                    .await
                    .unwrap_or_else(|_| vec!["public".into()]);
                let cap = conn.probe_capacity(&cfg).await.unwrap_or_default();
                let msg = format!(
                    "连接成功 ({}) · 空闲连接 {}/{} · {} 个 Schema",
                    test.detected_type.as_str(),
                    cap.free_connections,
                    cap.max_connections,
                    schemas.len()
                );
                orch.log(&format!("[连接测试成功] {} | {}", cfg.display_label(), msg));
                Ok((msg, schemas))
            }
            .await;

            match res {
                Ok((message, schemas)) => {
                    let _ = tx.send(AsyncEvent::ConnectionTested {
                        ok: true,
                        message,
                        schemas,
                    });
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::ConnectionTested {
                        ok: false,
                        message: format!("连接失败: {e}"),
                        schemas: Vec::new(),
                    });
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_load_explorer_schemas(&mut self, ctx: &eframe::egui::Context) {
        if self.explorer_conn_id.is_empty() {
            return;
        }
        self.explorer_loading = true;
        let conn_id = self.explorer_conn_id.clone();
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<Vec<String>, String> = async {
                let cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(conn_id.clone()),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let conn = reg.get(cfg.db_type).map_err(|e| e.to_string())?;
                conn.inspector()
                    .list_schemas(&cfg)
                    .await
                    .map_err(|e| e.to_string())
            }
            .await;

            match res {
                Ok(schemas) => {
                    let _ = tx.send(AsyncEvent::ExplorerSchemasLoaded { conn_id, schemas });
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::ExplorerTablesLoaded {
                        schema: "public".into(),
                        tables: Vec::new(),
                        duration_ms: 0.0,
                    });
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("加载 Schema 失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_load_explorer_tables(&mut self, ctx: &eframe::egui::Context) {
        if self.explorer_conn_id.is_empty() {
            return;
        }
        self.explorer_loading = true;
        let conn_id = self.explorer_conn_id.clone();
        let schema = self.explorer_schema.clone();
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let t0 = Instant::now();
            let res: Result<(String, Vec<TableSummary>), String> = async {
                let cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(conn_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let sch = if schema.trim().is_empty() {
                    cfg.schema.clone()
                } else {
                    schema
                };
                let conn = reg.get(cfg.db_type).map_err(|e| e.to_string())?;
                let tables = conn
                    .inspector()
                    .list_tables_fast(&cfg, &sch)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok((sch, tables))
            }
            .await;

            let dur = (t0.elapsed().as_secs_f64() * 10000.0).round() / 10.0;
            match res {
                Ok((sch, tables)) => {
                    let _ = tx.send(AsyncEvent::ExplorerTablesLoaded {
                        schema: sch,
                        tables,
                        duration_ms: dur,
                    });
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::ExplorerTablesLoaded {
                        schema: "public".into(),
                        tables: Vec::new(),
                        duration_ms: dur,
                    });
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("刷新表列表失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_probe_pair(&mut self, ctx: &eframe::egui::Context) {
        if self.src_conn_id.is_empty() || self.tgt_conn_id.is_empty() {
            self.push_toast(ToastKind::Warn, "请先选择源端与目标端数据库连接");
            return;
        }
        let src_id = self.src_conn_id.clone();
        let tgt_id = self.tgt_conn_id.clone();
        let prefer_sql = self.tuning.prefer_server_side_sql;
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<(ServerCapacity, ServerCapacity, TuningRecommendation), String> =
                async {
                    let src_cfg = store
                        .resolve_connection_ref(&ConnectionRef {
                            conn_id: Some(src_id),
                            ..Default::default()
                        })
                        .map_err(|e| e.to_string())?;
                    let tgt_cfg = store
                        .resolve_connection_ref(&ConnectionRef {
                            conn_id: Some(tgt_id),
                            ..Default::default()
                        })
                        .map_err(|e| e.to_string())?;
                    let src_conn = reg.get(src_cfg.db_type).map_err(|e| e.to_string())?;
                    let tgt_conn = reg.get(tgt_cfg.db_type).map_err(|e| e.to_string())?;
                    let src_cap = src_conn
                        .probe_capacity(&src_cfg)
                        .await
                        .map_err(|e| e.to_string())?;
                    let tgt_cap = tgt_conn
                        .probe_capacity(&tgt_cfg)
                        .await
                        .map_err(|e| e.to_string())?;
                    let is_same = src_cfg.is_same_instance(&tgt_cfg) && prefer_sql;
                    let rec = MigrationOrchestrator::calculate_smart_tuning_recommendation(
                        &src_cap, &tgt_cap, is_same,
                    );
                    orch.log(&format!(
                        "[双端容量评估] 推荐并发={} 线程, 分片={} 批, 流块={} KB ({})",
                        rec.recommended_concurrency,
                        rec.recommended_shards,
                        rec.recommended_chunk_kb,
                        rec.reason
                    ));
                    Ok((src_cap, tgt_cap, rec))
                }
                .await;

            match res {
                Ok((src_cap, tgt_cap, rec)) => {
                    let _ = tx.send(AsyncEvent::PairProbed {
                        src_cap,
                        tgt_cap,
                        rec,
                    });
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("容量评估失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_load_column_mapping(&mut self, ctx: &eframe::egui::Context) {
        if self.src_conn_id.is_empty() || self.src_table.trim().is_empty() {
            self.push_toast(ToastKind::Warn, "请先选择源端连接并指定源表名");
            return;
        }
        self.mapping_loading = true;
        let src_id = self.src_conn_id.clone();
        let tgt_id = if self.tgt_conn_id.is_empty() {
            self.src_conn_id.clone()
        } else {
            self.tgt_conn_id.clone()
        };
        let src_sch = self.src_schema.trim().to_string();
        let src_tbl = self.src_table.trim().to_string();
        let tgt_sch = self.tgt_schema.trim().to_string();
        let tgt_tbl = if self.tgt_table.trim().is_empty() {
            src_tbl.clone()
        } else {
            self.tgt_table.trim().to_string()
        };
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<VisualColumnMapping, String> = async {
                let src_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(src_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let tgt_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(tgt_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let s_sch = if src_sch.is_empty() {
                    src_cfg.schema.clone()
                } else {
                    src_sch
                };
                let t_sch = if tgt_sch.is_empty() {
                    tgt_cfg.schema.clone()
                } else {
                    tgt_sch
                };
                let src_conn = reg.get(src_cfg.db_type).map_err(|e| e.to_string())?;
                let src_ir = src_conn
                    .inspector()
                    .inspect_table_schema(&src_cfg, &s_sch, &src_tbl)
                    .await
                    .map_err(|e| e.to_string())?;
                let tgt_cols = if let Ok(tgt_conn) = reg.get(tgt_cfg.db_type) {
                    if tgt_conn
                        .inspector()
                        .table_exists(&tgt_cfg, &t_sch, &tgt_tbl)
                        .await
                        .unwrap_or(false)
                    {
                        tgt_conn
                            .inspector()
                            .inspect_table_schema(&tgt_cfg, &t_sch, &tgt_tbl)
                            .await
                            .ok()
                            .map(|ir| ir.columns)
                    } else {
                        None
                    }
                } else {
                    None
                };
                Ok(build_visual_mapping(
                    &src_ir,
                    tgt_cfg.db_type,
                    &t_sch,
                    &tgt_tbl,
                    tgt_cols.as_deref(),
                ))
            }
            .await;

            match res {
                Ok(m) => {
                    let _ = tx.send(AsyncEvent::ColumnMappingLoaded(m));
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("加载字段映射失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_preview_shards(&mut self, ctx: &eframe::egui::Context) {
        if self.src_conn_id.is_empty() || self.src_table.trim().is_empty() {
            self.push_toast(ToastKind::Warn, "请先选择源连接与源表名");
            return;
        }
        let src_id = self.src_conn_id.clone();
        let src_sch = self.src_schema.trim().to_string();
        let src_tbl = self.src_table.trim().to_string();
        let shard_params = self.shard_params.clone();
        let store = Arc::clone(&self.store);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<Vec<String>, String> = async {
                let src_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(src_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let s_sch = if src_sch.is_empty() {
                    src_cfg.schema.clone()
                } else {
                    src_sch
                };
                orch.build_shard_where_list(&src_cfg, &s_sch, &src_tbl, &shard_params, false)
                    .await
                    .map_err(|e| e.to_string())
            }
            .await;

            match res {
                Ok(clauses) => {
                    let _ = tx.send(AsyncEvent::ShardsPreviewed { clauses });
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("预览分片失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn request_start_job(&mut self, ctx: &eframe::egui::Context) {
        if self.orchestrator.is_running() {
            self.push_toast(ToastKind::Warn, "当前已有任务正在运行中");
            return;
        }
        let mut risks = Vec::new();
        if self.job_mode != JobMode::LocalBackup {
            if let Some(tgt) = self.conn_by_id(&self.tgt_conn_id) {
                if tgt.readonly_lock {
                    self.push_toast(
                        ToastKind::Error,
                        format!(
                            "目标连接 [{}] 已开启内核只读锁 (readonly_lock=true)，禁止写入！",
                            tgt.name
                        ),
                    );
                    return;
                }
                if tgt.env_tag == EnvTag::Prod {
                    risks.push(format!("目标端 [{}] 标记为生产环境 (PROD)", tgt.name));
                }
            }
            if self.tuning.target_pre_action == "TRUNCATE" {
                risks.push("目标表策略为 TRUNCATE（导入前清空目标表）".to_string());
            } else if self.tuning.target_pre_action == "DROP_CREATE" {
                risks.push("目标表策略为 DROP & CREATE（删除并重建目标表）".to_string());
            }
        }
        if !risks.is_empty() {
            self.pending_confirm = Some(PendingConfirm::StartHighRiskJob {
                description: format!(
                    "检测到高危写入风险：\n• {}\n\n确认继续执行迁移作业吗？",
                    risks.join("\n• ")
                ),
            });
            return;
        }
        self.spawn_execute_job(ctx, false);
    }

    pub fn spawn_execute_job(&mut self, ctx: &eframe::egui::Context, prod_ack: bool) {
        let mut tuning = self.tuning.clone();
        tuning.explicit_prod_write_ack = prod_ack;
        tuning.archive_format = Some(self.archive_format_choice.clone());
        tuning.gzip_level = match self.archive_format_choice.as_str() {
            "csv" => 0,
            "csv_gz_6" => 6,
            _ => 1,
        };

        let custom_mappings: Option<Vec<ColumnMappingSpec>> = if self.mapping_rows.is_empty() {
            None
        } else {
            let list: Vec<ColumnMappingSpec> = self
                .mapping_rows
                .iter()
                .filter(|r| r.enabled)
                .map(|r| ColumnMappingSpec {
                    source_col: r.src_col.clone(),
                    target_col: r.tgt_col.clone(),
                    transform: ColumnTransform::parse_loose(&r.transform),
                })
                .collect();
            if list.is_empty() {
                None
            } else {
                Some(list)
            }
        };

        let job_mode = self.job_mode;
        let src_id = self.src_conn_id.clone();
        let tgt_id = self.tgt_conn_id.clone();
        let src_sch = self.src_schema.trim().to_string();
        let src_tbl = self.src_table.trim().to_string();
        let tgt_sch = self.tgt_schema.trim().to_string();
        let tgt_tbl = if self.tgt_table.trim().is_empty() {
            src_tbl.clone()
        } else {
            self.tgt_table.trim().to_string()
        };
        let local_dir = self.local_dir.trim().to_string();
        let shard_params = self.shard_params.clone();
        let retry_failed_only = self.retry_failed_only;
        let force_new_job = self.force_new_job;

        let store = Arc::clone(&self.store);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.speed_history.clear();
        self.active_tab = WorkspaceTab::Monitor;
        self.push_toast(ToastKind::Info, "已在多核 Rust 引擎中启动作业");

        self.rt.spawn(async move {
            let res: Result<String, String> = async {
                match job_mode {
                    JobMode::DbSync => {
                        if src_tbl.is_empty() {
                            return Err("请先指定源表名".into());
                        }
                        let src_cfg = store
                            .resolve_connection_ref(&ConnectionRef {
                                conn_id: Some(src_id),
                                ..Default::default()
                            })
                            .map_err(|e| e.to_string())?;
                        let tgt_cfg = store
                            .resolve_connection_ref(&ConnectionRef {
                                conn_id: Some(tgt_id),
                                ..Default::default()
                            })
                            .map_err(|e| e.to_string())?;
                        if let Err(e) =
                            enforce_write_guard(&tgt_cfg, "DB_SYNC", tuning.explicit_prod_write_ack)
                        {
                            let _ = store.record_audit_log(
                                &tgt_cfg.id,
                                &tgt_cfg.name,
                                tgt_cfg.env_tag,
                                tgt_cfg.db_type,
                                "DB_SYNC",
                                &format!("{tgt_sch}.{tgt_tbl}"),
                                "BLOCKED",
                                0,
                                json!({}),
                                &e.to_string(),
                            );
                            return Err(e.to_string());
                        }
                        let s_sch = if src_sch.is_empty() {
                            src_cfg.schema.clone()
                        } else {
                            src_sch
                        };
                        let t_sch = if tgt_sch.is_empty() {
                            tgt_cfg.schema.clone()
                        } else {
                            tgt_sch
                        };
                        orch.run_db_to_db_sync(
                            src_cfg,
                            tgt_cfg,
                            s_sch,
                            src_tbl,
                            t_sch,
                            tgt_tbl,
                            shard_params,
                            tuning,
                            custom_mappings,
                            retry_failed_only,
                            force_new_job,
                        )
                        .await
                        .map_err(|e| e.to_string())
                    }
                    JobMode::LocalBackup => {
                        if src_tbl.is_empty() {
                            return Err("请先指定源表名".into());
                        }
                        let dir = validate_local_dir(&local_dir).map_err(|e| e.to_string())?;
                        let src_cfg = store
                            .resolve_connection_ref(&ConnectionRef {
                                conn_id: Some(src_id),
                                ..Default::default()
                            })
                            .map_err(|e| e.to_string())?;
                        let s_sch = if src_sch.is_empty() {
                            src_cfg.schema.clone()
                        } else {
                            src_sch
                        };
                        orch.run_backup_to_local(
                            src_cfg,
                            s_sch,
                            src_tbl,
                            dir.to_string_lossy().to_string(),
                            shard_params,
                            tuning,
                            retry_failed_only,
                            force_new_job,
                        )
                        .await
                        .map_err(|e| e.to_string())
                    }
                    JobMode::LocalRestore => {
                        let dir = validate_local_dir(&local_dir).map_err(|e| e.to_string())?;
                        let tgt_cfg = store
                            .resolve_connection_ref(&ConnectionRef {
                                conn_id: Some(tgt_id),
                                ..Default::default()
                            })
                            .map_err(|e| e.to_string())?;
                        if let Err(e) = enforce_write_guard(
                            &tgt_cfg,
                            "LOCAL_RESTORE",
                            tuning.explicit_prod_write_ack,
                        ) {
                            let _ = store.record_audit_log(
                                &tgt_cfg.id,
                                &tgt_cfg.name,
                                tgt_cfg.env_tag,
                                tgt_cfg.db_type,
                                "LOCAL_RESTORE",
                                &format!("{tgt_sch}.{tgt_tbl}"),
                                "BLOCKED",
                                0,
                                json!({}),
                                &e.to_string(),
                            );
                            return Err(e.to_string());
                        }
                        let t_sch = if tgt_sch.is_empty() {
                            tgt_cfg.schema.clone()
                        } else {
                            tgt_sch
                        };
                        orch.run_restore_from_local(
                            tgt_cfg,
                            t_sch,
                            tgt_tbl,
                            dir.to_string_lossy().to_string(),
                            tuning,
                            retry_failed_only,
                            force_new_job,
                        )
                        .await
                        .map_err(|e| e.to_string())
                    }
                }
            }
            .await;

            let _ = tx.send(AsyncEvent::JobFinished(res));
            ctx.request_repaint();
        });
    }

    pub fn spawn_restore_indexes(&mut self, ctx: &eframe::egui::Context) {
        let tgt_tbl = if self.tgt_table.trim().is_empty() {
            self.src_table.trim().to_string()
        } else {
            self.tgt_table.trim().to_string()
        };
        if self.tgt_conn_id.is_empty() || tgt_tbl.is_empty() {
            self.push_toast(ToastKind::Warn, "请先指定目标连接和目标表名");
            return;
        }
        let tgt_id = self.tgt_conn_id.clone();
        let tgt_sch = self.tgt_schema.trim().to_string();
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<String, String> = async {
                let tgt_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(tgt_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                enforce_write_guard(&tgt_cfg, "INDEX_RESTORE", true).map_err(|e| e.to_string())?;
                let sch = if tgt_sch.is_empty() {
                    tgt_cfg.schema.clone()
                } else {
                    tgt_sch
                };
                let backup = store
                    .load_index_backup(&tgt_cfg.endpoint_fingerprint(), &sch, &tgt_tbl)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("未找到 {sch}.{tgt_tbl} 的索引备份记录"))?;
                let conn = reg.get(tgt_cfg.db_type).map_err(|e| e.to_string())?;
                let hooks = conn
                    .lifecycle_hooks()
                    .ok_or_else(|| "当前目标方言不支持索引生命周期操作".to_string())?;
                let log_cb = orch.make_log_callback();
                hooks
                    .rebuild_indexes_and_constraints(&tgt_cfg, &backup, true, &log_cb)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(format!("索引与约束恢复完成 ({sch}.{tgt_tbl})"))
            }
            .await;
            match res {
                Ok(msg) => {
                    let _ = tx.send(AsyncEvent::Toast(ToastKind::Success, msg));
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("手动恢复索引失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_run_reconciliation(&mut self, ctx: &eframe::egui::Context) {
        if self.src_conn_id.is_empty()
            || self.tgt_conn_id.is_empty()
            || self.src_table.trim().is_empty()
        {
            self.push_toast(ToastKind::Warn, "请先配置源端、目标端连接及源表名");
            return;
        }
        self.recon_running = true;
        let src_id = self.src_conn_id.clone();
        let tgt_id = self.tgt_conn_id.clone();
        let src_sch = self.src_schema.trim().to_string();
        let src_tbl = self.src_table.trim().to_string();
        let tgt_sch = self.tgt_schema.trim().to_string();
        let tgt_tbl = if self.tgt_table.trim().is_empty() {
            src_tbl.clone()
        } else {
            self.tgt_table.trim().to_string()
        };
        let where_filter = self.recon_where.trim().to_string();
        let sum_cols: Vec<String> = self
            .recon_sum_cols
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let store = Arc::clone(&self.store);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<ReconciliationReport, String> = async {
                let src_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(src_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let tgt_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(tgt_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let s_sch = if src_sch.is_empty() {
                    src_cfg.schema.clone()
                } else {
                    src_sch
                };
                let t_sch = if tgt_sch.is_empty() {
                    tgt_cfg.schema.clone()
                } else {
                    tgt_sch
                };
                orch.run_reconciliation(
                    &src_cfg,
                    &tgt_cfg,
                    &s_sch,
                    &src_tbl,
                    &t_sch,
                    &tgt_tbl,
                    &where_filter,
                    &sum_cols,
                )
                .await
                .map_err(|e| e.to_string())
            }
            .await;

            match res {
                Ok(rep) => {
                    let _ = tx.send(AsyncEvent::ReconCompleted(rep));
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::ReconCompleted(ReconciliationReport {
                        source_table: src_tbl,
                        target_table: tgt_tbl,
                        where_filter,
                        all_matched: false,
                        metrics: Vec::new(),
                        duration_ms: 0,
                    }));
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("数据轧差失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_run_schema_diff(&mut self, ctx: &eframe::egui::Context) {
        if self.src_conn_id.is_empty()
            || self.tgt_conn_id.is_empty()
            || self.src_table.trim().is_empty()
        {
            self.push_toast(ToastKind::Warn, "请先配置源端、目标端连接及源表名");
            return;
        }
        self.diff_running = true;
        let src_id = self.src_conn_id.clone();
        let tgt_id = self.tgt_conn_id.clone();
        let src_sch = self.src_schema.trim().to_string();
        let src_tbl = self.src_table.trim().to_string();
        let tgt_sch = self.tgt_schema.trim().to_string();
        let tgt_tbl = if self.tgt_table.trim().is_empty() {
            src_tbl.clone()
        } else {
            self.tgt_table.trim().to_string()
        };
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<SchemaDiffReport, String> = async {
                let src_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(src_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let tgt_cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(tgt_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let s_sch = if src_sch.is_empty() {
                    src_cfg.schema.clone()
                } else {
                    src_sch
                };
                let t_sch = if tgt_sch.is_empty() {
                    tgt_cfg.schema.clone()
                } else {
                    tgt_sch
                };
                let src_conn = reg.get(src_cfg.db_type).map_err(|e| e.to_string())?;
                let tgt_conn = reg.get(tgt_cfg.db_type).map_err(|e| e.to_string())?;
                let src_ir = src_conn
                    .inspector()
                    .inspect_table_schema(&src_cfg, &s_sch, &src_tbl)
                    .await
                    .map_err(|e| e.to_string())?;
                let tgt_ir = tgt_conn
                    .inspector()
                    .inspect_table_schema(&tgt_cfg, &t_sch, &tgt_tbl)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(compute_schema_diff(&src_ir, &tgt_ir, tgt_cfg.db_type))
            }
            .await;

            match res {
                Ok(rep) => {
                    let _ = tx.send(AsyncEvent::SchemaDiffCompleted(rep));
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::SchemaDiffCompleted(SchemaDiffReport {
                        source_table: src_tbl,
                        target_table: tgt_tbl,
                        items: Vec::new(),
                        alter_script: String::new(),
                    }));
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("结构比对失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_refresh_radar(&mut self, ctx: &eframe::egui::Context) {
        if self.radar_conn_id.is_empty() {
            return;
        }
        self.radar_loading = true;
        let conn_id = self.radar_conn_id.clone();
        let include_all = self.radar_include_all;
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<(Vec<ServerSessionRow>, u64, String), String> = async {
                let cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(conn_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let conn = reg.get(cfg.db_type).map_err(|e| e.to_string())?;
                let rows = match conn.session_radar() {
                    Some(radar) => radar
                        .query_active_sessions(&cfg, include_all)
                        .await
                        .unwrap_or_default(),
                    None => Vec::new(),
                };
                let wal_lag = match conn.lag_probe() {
                    Some(p) => p.check_lag_bytes(&cfg).await.unwrap_or(0),
                    None => 0,
                };
                Ok((rows, wal_lag, cfg.display_label()))
            }
            .await;

            match res {
                Ok((rows, wal_lag_bytes, endpoint_label)) => {
                    let _ = tx.send(AsyncEvent::RadarLoaded {
                        rows,
                        wal_lag_bytes,
                        endpoint_label,
                    });
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::RadarLoaded {
                        rows: Vec::new(),
                        wal_lag_bytes: 0,
                        endpoint_label: String::new(),
                    });
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("刷新服务端会话失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_radar_cancel_pid(
        &mut self,
        ctx: &eframe::egui::Context,
        conn_id: String,
        pid: i64,
        terminate: bool,
    ) {
        let store = Arc::clone(&self.store);
        let reg = Arc::clone(&self.registry);
        let orch = Arc::clone(&self.orchestrator);
        let tx = self.tx.clone();
        let ctx = ctx.clone();

        self.rt.spawn(async move {
            let res: Result<bool, String> = async {
                let cfg = store
                    .resolve_connection_ref(&ConnectionRef {
                        conn_id: Some(conn_id),
                        ..Default::default()
                    })
                    .map_err(|e| e.to_string())?;
                let conn = reg.get(cfg.db_type).map_err(|e| e.to_string())?;
                let radar = conn
                    .session_radar()
                    .ok_or_else(|| "当前数据库方言不支持远程会话取消".to_string())?;
                let ok = radar
                    .cancel_backend_pid(&cfg, pid, terminate)
                    .await
                    .map_err(|e| e.to_string())?;
                let act = if terminate {
                    "RADAR_KILL"
                } else {
                    "RADAR_CANCEL"
                };
                let _ = store.record_audit_log(
                    &cfg.id,
                    &cfg.name,
                    cfg.env_tag,
                    cfg.db_type,
                    act,
                    &format!("PID={pid}"),
                    if ok { "SUCCESS" } else { "NOOP" },
                    0,
                    json!({}),
                    "",
                );
                orch.log(&format!(
                    "[服务端会话干预] 对 PID={pid} 执行 {act}: {}",
                    if ok { "成功" } else { "已结束" }
                ));
                Ok(ok)
            }
            .await;

            match res {
                Ok(ok) => {
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Success,
                        format!(
                            "PID={pid} {} {}",
                            if terminate { "强杀" } else { "取消" },
                            if ok {
                                "指令已送达"
                            } else {
                                "会话已结束"
                            }
                        ),
                    ));
                }
                Err(e) => {
                    let _ = tx.send(AsyncEvent::Toast(
                        ToastKind::Error,
                        format!("会话干预失败: {e}"),
                    ));
                }
            }
            ctx.request_repaint();
        });
    }

    pub fn spawn_refresh_audit_logs(&mut self, ctx: &eframe::egui::Context) {
        self.audit_loading = true;
        let store = Arc::clone(&self.store);
        let tx = self.tx.clone();
        let ctx = ctx.clone();
        self.rt.spawn(async move {
            let rows = store.list_audit_logs(200).unwrap_or_default();
            let _ = tx.send(AsyncEvent::AuditLogsLoaded(rows));
            ctx.request_repaint();
        });
    }
}
