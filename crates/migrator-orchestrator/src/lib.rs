//! Concurrent Tokio Migration Orchestrator supporting:
//! - DB_SYNC (auto-planned Tier 1 Server SQL / Tier 2 Zero-Parse Wire Pipe / Tier 3 CanonicalBatch)
//! - LOCAL_BACKUP (.csv / .csv.gz / .csv.zst with atomic `.part` rename & manifest.json)
//! - LOCAL_RESTORE (compatible with both v2 manifests and legacy Python v5 backups)
//! - Dual-Level Stop (Safe Stop vs Force Abort with out-of-band `NativeCancelHandle`)
//! - 3-second TTL WAL lag throttling, Merge-Union index lifecycle, PROD WriteGuard & Audit Logs
//! - Cross-database Data Reconciliation (`COUNT(1)` + `SUM(...)`).

use chrono::Local;
use connector_local_file::{
    discover_shard_files, load_archive_manifest, restore_archive_via_batches,
    sanitize_filename_segment, stream_archive_to_raw_bytes, write_archive_manifest,
    write_batches_to_archive, write_raw_bytes_to_archive, ArchiveFormat,
};
use migrator_model::{
    ActiveShardTelemetry, ColumnMappingSpec, ColumnMetadata, ColumnTransform, DbKind, LogEntry,
    MigratorError, MigratorResult, ReconciliationMetric, ReconciliationReport,
    ResolvedConnectionConfig, ServerCapacity, ShardParams, ShardRecord, TargetPreAction,
    TelemetrySnapshot, TuningParams, TuningRecommendation,
};
use migrator_pipeline::{
    plan_transfer_tier, run_tier3_batch_shard, LiveShardCounters, TransferTier,
};
use migrator_sharding::ShardingEngine;
use migrator_spi::{
    enforce_write_guard, ConnectorRegistry, DatabaseConnector, LogCallback, NativeCancelHandle,
    TargetTableDdlSpec,
};
use migrator_store::StateStore;
use migrator_type_system::map_type_to_target;
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, Semaphore};
use tokio_util::sync::CancellationToken;

struct ActiveShardSlot {
    where_clause: String,
    counters: Arc<LiveShardCounters>,
    start_time: Instant,
}

struct TelemetryState {
    job_id: String,
    transfer_tier: String,
    completed_shards: u32,
    total_shards: u32,
    committed_rows: u64,
    committed_bytes: u64,
    est_total_rows: u64,
    start_wall: Option<Instant>,
    phase_text: String,
    last_summary: String,
    active_shards: BTreeMap<u32, ActiveShardSlot>,
    cancel_handles: HashMap<String, Arc<dyn NativeCancelHandle>>,
}

impl Default for TelemetryState {
    fn default() -> Self {
        Self {
            job_id: String::new(),
            transfer_tier: String::new(),
            completed_shards: 0,
            total_shards: 0,
            committed_rows: 0,
            committed_bytes: 0,
            est_total_rows: 0,
            start_wall: None,
            phase_text: "就绪".to_string(),
            last_summary: String::new(),
            active_shards: BTreeMap::new(),
            cancel_handles: HashMap::new(),
        }
    }
}

struct LogState {
    seq: u64,
    buffer: VecDeque<LogEntry>,
}

struct StopControl {
    safe_stop: CancellationToken,
    force_abort: CancellationToken,
}

impl Default for StopControl {
    fn default() -> Self {
        let safe_stop = CancellationToken::new();
        let force_abort = CancellationToken::new();
        Self {
            safe_stop,
            force_abort,
        }
    }
}

struct WalCache {
    last_checked: Option<Instant>,
    last_lag_bytes: u64,
}

/// Core singleton orchestrator managing jobs, telemetry, logs, and cancellation.
pub struct MigrationOrchestrator {
    pub store: Arc<StateStore>,
    pub registry: Arc<ConnectorRegistry>,
    is_running: AtomicBool,
    shards_version: AtomicU64,
    telemetry: Mutex<TelemetryState>,
    logs: Mutex<LogState>,
    stop_ctrl: Mutex<StopControl>,
    wal_cache: Mutex<WalCache>,
    event_tx: broadcast::Sender<String>,
}

impl MigrationOrchestrator {
    pub fn new(store: Arc<StateStore>, registry: Arc<ConnectorRegistry>) -> Arc<Self> {
        let (event_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            store,
            registry,
            is_running: AtomicBool::new(false),
            shards_version: AtomicU64::new(1),
            telemetry: Mutex::new(TelemetryState::default()),
            logs: Mutex::new(LogState {
                seq: 0,
                buffer: VecDeque::with_capacity(1500),
            }),
            stop_ctrl: Mutex::new(StopControl::default()),
            wal_cache: Mutex::new(WalCache {
                last_checked: None,
                last_lag_bytes: 0,
            }),
            event_tx,
        })
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<String> {
        self.event_tx.subscribe()
    }

    fn emit_sse(&self, event_kind: &str) {
        let _ = self.event_tx.send(event_kind.to_string());
    }

    pub fn is_running(&self) -> bool {
        self.is_running.load(Ordering::SeqCst)
    }

    pub fn shards_version(&self) -> u64 {
        self.shards_version.load(Ordering::SeqCst)
    }

    pub fn bump_shards_version(&self) {
        self.shards_version.fetch_add(1, Ordering::SeqCst);
        self.emit_sse("shards");
    }

    pub fn try_acquire_run_lock(&self) -> MigratorResult<()> {
        if self
            .is_running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(MigratorError::Conflict(
                "当前已有任务正在运行，请先暂停或中止当前任务".into(),
            ));
        }
        let mut ctrl = self.stop_ctrl.lock().unwrap();
        *ctrl = StopControl::default();
        Ok(())
    }

    fn current_tokens(&self) -> (CancellationToken, CancellationToken) {
        let ctrl = self.stop_ctrl.lock().unwrap();
        (ctrl.safe_stop.clone(), ctrl.force_abort.clone())
    }

    pub fn log(&self, text: &str) {
        let ts = Local::now().format("%H:%M:%S");
        let line = format!("[{ts}] {text}");
        let level = if line.contains("==========") {
            "banner"
        } else if [
            "失败",
            "异常",
            "错误",
            "FAILED",
            "ERROR",
            "立即强行中止",
            "已强行中止",
            "拦截",
        ]
        .iter()
        .any(|k| line.contains(k))
        {
            "error"
        } else if ["限流", "跳过", "回退", "告警", "安全暂停", "暂停"]
            .iter()
            .any(|k| line.contains(k))
        {
            "warn"
        } else if ["完成", "成功", "SUCCESS"].iter().any(|k| line.contains(k)) {
            "success"
        } else {
            "info"
        };

        let mut logs = self.logs.lock().unwrap();
        logs.seq += 1;
        let seq = logs.seq;
        if logs.buffer.len() >= 1500 {
            logs.buffer.pop_front();
        }
        logs.buffer.push_back(LogEntry {
            seq,
            text: line,
            level: level.to_string(),
        });
        drop(logs);
        self.emit_sse("log");
    }

    pub fn make_log_callback(self: &Arc<Self>) -> LogCallback {
        let me = Arc::clone(self);
        Arc::new(move |msg: &str| me.log(msg))
    }

    pub fn get_logs_since(&self, since_seq: u64) -> (u64, Vec<LogEntry>) {
        let logs = self.logs.lock().unwrap();
        let items = logs
            .buffer
            .iter()
            .filter(|e| e.seq > since_seq)
            .cloned()
            .collect();
        (logs.seq, items)
    }

    pub fn clear_logs(&self) {
        let mut logs = self.logs.lock().unwrap();
        logs.buffer.clear();
    }

    pub fn request_safe_stop(&self) {
        if !self.is_running() {
            return;
        }
        let ctrl = self.stop_ctrl.lock().unwrap();
        ctrl.safe_stop.cancel();
        drop(ctrl);
        {
            let mut t = self.telemetry.lock().unwrap();
            t.phase_text = "正在等待当前分片完成后暂停...".to_string();
        }
        self.log("[安全暂停] 已收到暂停信号！不会再派发新分片，正在等待当前运行中的分片自然提交（若需立即切断，请点击【强行中止】）...");
    }

    pub fn request_force_abort(self: &Arc<Self>) {
        if !self.is_running() {
            return;
        }
        {
            let ctrl = self.stop_ctrl.lock().unwrap();
            ctrl.safe_stop.cancel();
            ctrl.force_abort.cancel();
        }
        let handles: Vec<Arc<dyn NativeCancelHandle>> = {
            let mut t = self.telemetry.lock().unwrap();
            t.phase_text = "正在秒级切断流并回滚未完成分片...".to_string();
            t.cancel_handles.values().cloned().collect()
        };

        self.log(&format!(
            "[立即强行中止] 正在秒级切断所有有界管道，并向 {} 个活动数据库连接发送底层取消指令...",
            handles.len()
        ));

        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut ok_cnt = 0usize;
            for h in handles {
                if h.cancel().await.is_ok() {
                    ok_cnt += 1;
                }
            }
            me.log(&format!(
                "[立即强行中止] 已向数据库服务端发送 {ok_cnt} 个底层连接中断信号，未提交分片事务将自动回滚并重置为 PENDING！"
            ));
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn init_telemetry(
        &self,
        job_id: String,
        transfer_tier: String,
        completed: u32,
        total: u32,
        committed_rows: u64,
        committed_bytes: u64,
        est_total_rows: u64,
        phase: String,
    ) {
        let mut t = self.telemetry.lock().unwrap();
        t.job_id = job_id;
        t.transfer_tier = transfer_tier;
        t.completed_shards = completed;
        t.total_shards = total;
        t.committed_rows = committed_rows;
        t.committed_bytes = committed_bytes;
        t.est_total_rows = est_total_rows;
        t.start_wall = Some(Instant::now());
        t.phase_text = phase;
        t.active_shards.clear();
        t.cancel_handles.clear();
    }

    fn register_active_shard(&self, shard_id: u32, where_clause: String) -> Arc<LiveShardCounters> {
        let counters = Arc::new(LiveShardCounters::default());
        let mut t = self.telemetry.lock().unwrap();
        t.active_shards.insert(
            shard_id,
            ActiveShardSlot {
                where_clause,
                counters: Arc::clone(&counters),
                start_time: Instant::now(),
            },
        );
        counters
    }

    fn register_cancel_handle(&self, key: String, handle: Arc<dyn NativeCancelHandle>) {
        let mut t = self.telemetry.lock().unwrap();
        t.cancel_handles.insert(key, handle);
    }

    fn unregister_cancel_handle(&self, key: &str) {
        let mut t = self.telemetry.lock().unwrap();
        t.cancel_handles.remove(key);
    }

    fn complete_active_shard(&self, shard_id: u32, rows: u64, bytes: u64, verb: &str) {
        let mut t = self.telemetry.lock().unwrap();
        t.active_shards.remove(&shard_id);
        t.completed_shards += 1;
        t.committed_rows += rows;
        t.committed_bytes += bytes;
        t.phase_text = format!("{verb} {}/{} 分片", t.completed_shards, t.total_shards);
    }

    fn fail_active_shard(&self, shard_id: u32) {
        let mut t = self.telemetry.lock().unwrap();
        t.active_shards.remove(&shard_id);
    }

    fn finish_job(&self, summary: String) {
        {
            let mut t = self.telemetry.lock().unwrap();
            t.active_shards.clear();
            t.cancel_handles.clear();
            t.phase_text = "已结束".to_string();
            t.last_summary = summary;
        }
        self.is_running.store(false, Ordering::SeqCst);
        self.bump_shards_version();
        self.emit_sse("finished");
    }

    pub fn get_telemetry_snapshot(&self) -> TelemetrySnapshot {
        let t = self.telemetry.lock().unwrap();
        let mut inflight_rows = 0u64;
        let mut inflight_bytes = 0u64;
        let mut active_list = Vec::with_capacity(t.active_shards.len());
        let now = Instant::now();

        for (&sid, slot) in &t.active_shards {
            let (sr, sb) = slot.counters.snapshot();
            inflight_rows += sr;
            inflight_bytes += sb;
            active_list.push(ActiveShardTelemetry {
                shard_id: sid,
                where_clause: slot.where_clause.clone(),
                rows: sr,
                bytes: sb,
                elapsed: now.duration_since(slot.start_time).as_secs_f64().max(0.01),
            });
        }

        let live_rows = t.committed_rows + inflight_rows;
        let live_bytes = t.committed_bytes + inflight_bytes;
        let elapsed = t
            .start_wall
            .map(|w| w.elapsed().as_secs_f64().max(0.001))
            .unwrap_or(0.001);

        let shard_pct = if t.total_shards > 0 {
            (f64::from(t.completed_shards) / f64::from(t.total_shards)) * 100.0
        } else {
            0.0
        };
        let overall_pct = if t.total_shards > 0 && t.completed_shards >= t.total_shards {
            100.0
        } else if t.est_total_rows > 0 {
            let row_pct = ((live_rows as f64 / t.est_total_rows as f64) * 100.0).min(99.5);
            if t.total_shards == 1 {
                row_pct
            } else {
                shard_pct.max(row_pct)
            }
        } else {
            shard_pct
        };

        TelemetrySnapshot {
            job_id: t.job_id.clone(),
            is_running: self.is_running(),
            completed: t.completed_shards,
            total: t.total_shards,
            rows_total: live_rows,
            est_total_rows: t.est_total_rows,
            bytes_total: live_bytes,
            elapsed_sec: elapsed,
            pct: overall_pct,
            status_text: t.phase_text.clone(),
            last_summary: t.last_summary.clone(),
            transfer_tier: t.transfer_tier.clone(),
            active_shards: active_list,
        }
    }

    pub fn calculate_smart_tuning_recommendation(
        src_cap: &ServerCapacity,
        tgt_cap: &ServerCapacity,
        is_same_server_direct: bool,
    ) -> TuningRecommendation {
        let cpu_count = num_cpus::get().max(2) as u32;
        let db_conn_cap = (src_cap.free_connections.min(tgt_cap.free_connections) / 4).max(2);
        let tgt_workers = tgt_cap.max_worker_processes.max(2);
        let dn_count = src_cap.dws_dn_count.max(tgt_cap.dws_dn_count);

        let (rec_concurrency, reason) = if is_same_server_direct {
            let base = if dn_count > 0 {
                dn_count * 2
            } else {
                tgt_workers
            };
            let c = base.clamp(4, 16).min(db_conn_cap);
            (
                c,
                "同实例服务端直传模式（数据不经本机网卡，由数据库服务器内部并发执行）".to_string(),
            )
        } else {
            let local_safe = cpu_count.saturating_sub(2).clamp(2, 8);
            let server_safe = (if dn_count > 0 { dn_count } else { tgt_workers })
                .clamp(2, 12)
                .min(db_conn_cap);
            let c = local_safe.min(server_safe).max(1);
            let dn_str = if dn_count > 0 {
                format!(" / DWS {dn_count} DN节点")
            } else {
                String::new()
            };
            (
                c,
                format!(
                    "兼顾服务端承载力 (源余量 {} 连接 / 目标 {} Worker{dn_str}) 与本机安全水位 ({cpu_count} 核保留余量)",
                    src_cap.free_connections, tgt_workers
                ),
            )
        };

        TuningRecommendation {
            recommended_concurrency: rec_concurrency,
            recommended_shards: (rec_concurrency * 8).max(16),
            recommended_chunk_kb: 512,
            reason,
        }
    }

    async fn wait_for_wal_lag_if_needed(
        &self,
        tgt_conn: &Arc<dyn DatabaseConnector>,
        tgt_cfg: &ResolvedConnectionConfig,
        threshold_gb: f64,
        shard_id: u32,
        safe_stop: &CancellationToken,
        force_abort: &CancellationToken,
    ) {
        if threshold_gb <= 0.0 {
            return;
        }
        let Some(probe) = tgt_conn.lag_probe() else {
            return;
        };
        let threshold_bytes = (threshold_gb * 1024.0 * 1024.0 * 1024.0) as u64;

        while !safe_stop.is_cancelled() && !force_abort.is_cancelled() {
            let lag_bytes = {
                let cached = {
                    let cache = self.wal_cache.lock().unwrap();
                    if let Some(ts) = cache.last_checked {
                        if ts.elapsed() < Duration::from_secs(3) {
                            Some(cache.last_lag_bytes)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };
                match cached {
                    Some(v) => v,
                    None => {
                        let fresh = probe.check_lag_bytes(tgt_cfg).await.unwrap_or(0);
                        let mut cache = self.wal_cache.lock().unwrap();
                        cache.last_checked = Some(Instant::now());
                        cache.last_lag_bytes = fresh;
                        fresh
                    }
                }
            };

            if lag_bytes <= threshold_bytes {
                break;
            }
            let lag_gb = lag_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            self.log(&format!(
                "[WAL防爆盘限流] 分片 #{shard_id} 完成后检测到备库未重放 WAL 延迟为 {lag_gb:.2} GB (超过阈值 {threshold_gb:.2} GB)，暂停 5 秒等待备库追平..."
            ));
            for _ in 0..10 {
                if safe_stop.is_cancelled() || force_abort.is_cancelled() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }

    pub async fn build_shard_where_list(
        &self,
        src_cfg: &ResolvedConnectionConfig,
        source_schema: &str,
        source_table: &str,
        shard_params: &ShardParams,
        log_output: bool,
    ) -> MigratorResult<Vec<String>> {
        let connector = self.registry.get(src_cfg.db_type)?;
        let dialect = connector.dialect();
        let mode = shard_params.mode.trim().to_uppercase();

        match mode.as_str() {
            "HASH_MOD" => {
                let mut col = shard_params.dist_column.trim().to_string();
                if col.is_empty() {
                    let info = connector
                        .inspector()
                        .inspect_table_schema(src_cfg, source_schema, source_table)
                        .await?;
                    col = info.recommended_col;
                    if log_output {
                        self.log(&format!(
                            "[智能分片] 未手动指定分布键，已自动探测源表最佳分布/主键列: `{col}`"
                        ));
                    }
                }
                let clauses = ShardingEngine::generate_hash_mod_shards(
                    dialect,
                    &col,
                    shard_params.dist_shards,
                    shard_params.dist_include_nulls,
                    &shard_params.dist_base_filter,
                )?;
                if log_output {
                    self.log(&format!(
                        "[智能分片-哈希取模] 已按字段 `{col}` 生成 {} 个并发分片。",
                        clauses.len()
                    ));
                }
                Ok(clauses)
            }
            "TIME" => {
                let clauses = ShardingEngine::generate_time_shards(
                    dialect,
                    &shard_params.time_column,
                    &shard_params.time_start,
                    &shard_params.time_end,
                    &shard_params.time_granularity,
                )?;
                if log_output {
                    self.log(&format!(
                        "[智能分片-时间区间] 按时间字段 `{}` ({}) 自动生成了 {} 个分片区间。",
                        shard_params.time_column,
                        shard_params.time_granularity,
                        clauses.len()
                    ));
                }
                Ok(clauses)
            }
            "NUMERIC" => {
                let col = shard_params.num_column.trim();
                let n = shard_params.num_shards.max(1);
                if log_output {
                    self.log(&format!(
                        "[智能分片-数值区间] 正在查询源表 {source_schema}.{source_table} 数值列 `{col}` 的 MIN/MAX 边界..."
                    ));
                }
                match connector
                    .inspector()
                    .query_numeric_bounds(src_cfg, source_schema, source_table, col)
                    .await
                {
                    Ok(Some((min_v, max_v))) => {
                        let clauses = ShardingEngine::generate_numeric_shards_from_bounds(
                            dialect,
                            col,
                            min_v,
                            max_v,
                            n,
                            shard_params.include_nulls,
                        )?;
                        if log_output {
                            self.log(&format!(
                                "[智能分片-数值区间] 数值列 `{col}` 范围 [{min_v}, {max_v}] 已均匀切分为 {} 个区间。",
                                clauses.len()
                            ));
                        }
                        Ok(clauses)
                    }
                    Ok(None) => Ok(vec!["1=1".to_string()]),
                    Err(ex) => {
                        if log_output {
                            self.log(&format!(
                                "[智能分片自动容错] 列 `{col}` 非纯整数 ({ex})，已自动切换为【哈希取模分片】切分 {n} 批！"
                            ));
                        }
                        ShardingEngine::generate_hash_mod_shards(
                            dialect,
                            col,
                            n,
                            shard_params.include_nulls,
                            "",
                        )
                    }
                }
            }
            _ => {
                let mut auto_col = shard_params.custom_auto_dist_col.trim().to_string();
                let auto_n = shard_params.custom_auto_shards;
                if auto_n > 1 && auto_col.is_empty() {
                    let info = connector
                        .inspector()
                        .inspect_table_schema(src_cfg, source_schema, source_table)
                        .await?;
                    auto_col = info.recommended_col;
                    if log_output {
                        self.log(&format!(
                            "[1=1 自动哈希分片] 已自动探测推荐列 `{auto_col}` 拆分为 {auto_n} 个哈希分片！"
                        ));
                    }
                }
                let clauses = ShardingEngine::parse_custom_where_list(
                    dialect,
                    &shard_params.custom_where,
                    &auto_col,
                    auto_n,
                )?;
                if log_output {
                    self.log(&format!(
                        "[智能分片] 自定义/全表模式共生成 {} 个执行分片。",
                        clauses.len()
                    ));
                }
                Ok(clauses)
            }
        }
    }

    // =========================================================================
    // JOB 1: DB_SYNC (Homogeneous Tier 1/2 + Heterogeneous Tier 3)
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub async fn run_db_to_db_sync(
        self: Arc<Self>,
        src_cfg: ResolvedConnectionConfig,
        tgt_cfg: ResolvedConnectionConfig,
        source_schema: String,
        source_table: String,
        target_schema: String,
        target_table: String,
        shard_params: ShardParams,
        tuning: TuningParams,
        custom_mappings: Option<Vec<ColumnMappingSpec>>,
        retry_failed_only: bool,
        force_new_job: bool,
    ) -> MigratorResult<String> {
        let start_wall = Instant::now();
        let log_cb = self.make_log_callback();

        let res = self
            .run_db_to_db_sync_inner(
                &src_cfg,
                &tgt_cfg,
                &source_schema,
                &source_table,
                &target_schema,
                &target_table,
                &shard_params,
                &tuning,
                custom_mappings.as_deref(),
                retry_failed_only,
                force_new_job,
                &log_cb,
                start_wall,
            )
            .await;

        match res {
            Ok(summary) => {
                let _ = self.store.record_audit_log(
                    &tgt_cfg.id,
                    &tgt_cfg.name,
                    tgt_cfg.env_tag,
                    tgt_cfg.db_type,
                    "DB_SYNC",
                    &format!("{target_schema}.{target_table}"),
                    "SUCCESS",
                    start_wall.elapsed().as_millis() as u64,
                    json!({ "source": format!("{source_schema}.{source_table}"), "summary": summary }),
                    "",
                );
                self.finish_job(summary.clone());
                Ok(summary)
            }
            Err(e) => {
                let msg = format!("任务异常中止: {e}");
                self.log(&format!("[任务致命异常] {e}"));
                let _ = self.store.record_audit_log(
                    &tgt_cfg.id,
                    &tgt_cfg.name,
                    tgt_cfg.env_tag,
                    tgt_cfg.db_type,
                    "DB_SYNC",
                    &format!("{target_schema}.{target_table}"),
                    "FAILED",
                    start_wall.elapsed().as_millis() as u64,
                    json!({ "source": format!("{source_schema}.{source_table}") }),
                    &e.to_string(),
                );
                self.finish_job(msg);
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_db_to_db_sync_inner(
        self: &Arc<Self>,
        src_cfg: &ResolvedConnectionConfig,
        tgt_cfg: &ResolvedConnectionConfig,
        source_schema: &str,
        source_table: &str,
        target_schema: &str,
        target_table: &str,
        shard_params: &ShardParams,
        tuning: &TuningParams,
        custom_mappings: Option<&[ColumnMappingSpec]>,
        retry_failed_only: bool,
        force_new_job: bool,
        log_cb: &LogCallback,
        start_wall: Instant,
    ) -> MigratorResult<String> {
        // 1. Kernel WriteGuard enforcement (blocks PROD / readonly_lock before touching target DB!)
        enforce_write_guard(tgt_cfg, "DB_SYNC", tuning.explicit_prod_write_ack)?;

        let src_conn = self.registry.get(src_cfg.db_type)?;
        let tgt_conn = self.registry.get(tgt_cfg.db_type)?;

        let has_row_transforms = custom_mappings
            .map(|ms| {
                ms.iter()
                    .any(|m| !matches!(m.transform, ColumnTransform::None))
            })
            .unwrap_or(false);
        let tier = plan_transfer_tier(
            src_cfg,
            tgt_cfg,
            src_conn.as_ref(),
            tgt_conn.as_ref(),
            tuning,
            has_row_transforms,
        );

        self.log(&format!(
            "========== 启动同步任务 [{} | {} -> {}]: {source_schema}.{source_table} -> {target_schema}.{target_table} ==========",
            tier.display_label(),
            src_cfg.db_type.as_str(),
            tgt_cfg.db_type.as_str()
        ));

        let est_total_rows = src_conn
            .inspector()
            .get_table_estimated_rows(src_cfg, source_schema, source_table)
            .await
            .unwrap_or(0);
        if est_total_rows > 0 {
            self.log(&format!(
                "[容量预估] 源表系统统计估算行数约为: {est_total_rows} 行。"
            ));
        }

        // 2. Build shards and evaluate checkpoint resume FIRST (before pre-actions!)
        let where_clauses = self
            .build_shard_where_list(src_cfg, source_schema, source_table, shard_params, true)
            .await?;

        let (job_id, shards, is_resumed) = self.store.find_or_create_job(
            "DB_SYNC",
            &src_cfg.endpoint_fingerprint(),
            source_schema,
            source_table,
            &tgt_cfg.endpoint_fingerprint(),
            target_schema,
            target_table,
            "",
            &shard_params.mode,
            &where_clauses,
            force_new_job,
            custom_mappings,
        )?;

        let succ_cnt = shards.iter().filter(|s| s.status == "SUCCESS").count();
        let has_completed_shards = is_resumed && succ_cnt > 0;
        if is_resumed {
            self.log(&format!(
                "[断点续传] 匹配到历史任务状态，共 {} 个分片，其中 {} 个已成功将自动跳过。",
                shards.len(),
                succ_cnt
            ));
        }

        // 3. Inspect source schema, execute safe pre-action (SKIPPED on resume!), auto-create & align columns
        let src_ir = src_conn
            .inspector()
            .inspect_table_schema(src_cfg, source_schema, source_table)
            .await?;
        if src_ir.columns.is_empty() {
            return Err(MigratorError::Validation(format!(
                "源表 {source_schema}.{source_table} 未找到任何有效列！"
            )));
        }

        let mut tgt_exists = tgt_conn
            .inspector()
            .table_exists(tgt_cfg, target_schema, target_table)
            .await?;
        let pre_action = TargetPreAction::parse_loose(&tuning.target_pre_action);

        if tgt_exists && !has_completed_shards && pre_action != TargetPreAction::Append {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                let _ = self.store.record_audit_log(
                    &tgt_cfg.id,
                    &tgt_cfg.name,
                    tgt_cfg.env_tag,
                    tgt_cfg.db_type,
                    match pre_action {
                        TargetPreAction::Truncate => "PRE_TRUNCATE",
                        TargetPreAction::DropCreate => "PRE_DROP_CREATE",
                        TargetPreAction::Append => "PRE_APPEND",
                    },
                    &format!("{target_schema}.{target_table}"),
                    "EXECUTED",
                    0,
                    json!({}),
                    "",
                );
                hooks
                    .execute_pre_action(tgt_cfg, target_schema, target_table, pre_action, log_cb)
                    .await?;
                if pre_action == TargetPreAction::DropCreate {
                    tgt_exists = false;
                }
            }
        } else if tgt_exists && has_completed_shards && pre_action != TargetPreAction::Append {
            self.log(&format!(
                "[断点续传保护] 已检测到 {} 个历史成功分片，强制跳过目标表前置动作 ({}) 以防止清空已同步数据！",
                succ_cnt,
                pre_action.as_str()
            ));
        }

        if !tgt_exists {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                let ddl_cols: Vec<ColumnMetadata> = src_ir
                    .columns
                    .iter()
                    .map(|c| {
                        let mapped =
                            map_type_to_target(src_ir.dialect, &c.data_type, tgt_cfg.db_type);
                        ColumnMetadata {
                            column_name: c.column_name.clone(),
                            data_type: mapped.target_sql_type,
                            canonical_type: Some(mapped.canonical),
                            not_null: c.not_null,
                            column_default: None,
                            comment: c.comment.clone(),
                        }
                    })
                    .collect();
                let dist_hint = if !shard_params.dist_column.trim().is_empty() {
                    Some(shard_params.dist_column.trim().to_string())
                } else if !src_ir.dist_key.is_empty() {
                    Some(src_ir.dist_key.clone())
                } else if !src_ir.pk_col.is_empty() {
                    Some(src_ir.pk_col.clone())
                } else {
                    None
                };
                let pk_cols = if src_ir.pk_col.is_empty() {
                    vec![]
                } else {
                    vec![src_ir.pk_col.clone()]
                };
                let spec = TargetTableDdlSpec {
                    schema: target_schema.to_string(),
                    table: target_table.to_string(),
                    columns: ddl_cols,
                    dist_key_hint: dist_hint,
                    pk_columns: pk_cols,
                    orientation: None,
                };
                hooks
                    .ensure_schema_and_create_table(tgt_cfg, &spec, log_cb)
                    .await?;
            }
        }

        let tgt_ir = tgt_conn
            .inspector()
            .inspect_table_schema(tgt_cfg, target_schema, target_table)
            .await?;
        let (aligned_src_cols, aligned_tgt_cols, aligned_transforms) =
            align_columns(&src_ir.columns, &tgt_ir.columns, custom_mappings, log_cb)?;

        // 4. Target index backup (Merge-Union) + drop + autovacuum + UNLOGGED
        let mut backed_up_indexes = None;
        if let Some(hooks) = tgt_conn.lifecycle_hooks() {
            if tuning.drop_and_rebuild_indexes {
                let current_idx = hooks
                    .fetch_indexes_and_constraints(tgt_cfg, target_schema, target_table)
                    .await?;
                let merged = self
                    .store
                    .merge_and_save_index_backup(&tgt_cfg.endpoint_fingerprint(), &current_idx)?;
                if !merged.constraints.is_empty() || !merged.indexes.is_empty() {
                    self.log(&format!(
                        "[索引备份] 已安全合并持久化 {} 个约束和 {} 个二级索引。",
                        merged.constraints.len(),
                        merged.indexes.len()
                    ));
                    backed_up_indexes = Some(merged);
                }
                if !current_idx.constraints.is_empty() || !current_idx.indexes.is_empty() {
                    hooks
                        .drop_indexes_and_constraints(tgt_cfg, &current_idx, log_cb)
                        .await?;
                }
            }
            if tuning.disable_autovacuum {
                let _ = hooks
                    .set_autovacuum(tgt_cfg, target_schema, target_table, false, log_cb)
                    .await;
            }
        }

        let mut unlogged_active = false;
        if tuning.try_unlogged {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                unlogged_active = hooks
                    .try_set_unlogged_mode(tgt_cfg, target_schema, target_table, true, log_cb)
                    .await
                    .unwrap_or(false);
            }
        }

        // 5. Select pending shards (honoring distinct `retry_failed_only` semantics)
        let pending_shards: Vec<ShardRecord> = shards
            .iter()
            .filter(|s| {
                if s.status == "SUCCESS" {
                    return false;
                }
                if retry_failed_only {
                    s.status == "FAILED" || s.status == "PENDING"
                } else {
                    true
                }
            })
            .cloned()
            .collect();

        let total_shards = shards.len() as u32;
        let completed_shards = succ_cnt as u32;
        let committed_rows: u64 = shards
            .iter()
            .filter(|s| s.status == "SUCCESS")
            .map(|s| s.rows_transferred)
            .sum();
        let committed_bytes: u64 = shards
            .iter()
            .filter(|s| s.status == "SUCCESS")
            .map(|s| s.bytes_transferred)
            .sum();
        let max_workers = tuning.concurrency.clamp(1, 32) as usize;
        let copy_chunk_bytes = (tuning.copy_chunk_kb.max(64) as usize) * 1024;

        self.init_telemetry(
            job_id.clone(),
            tier.display_label().to_string(),
            completed_shards,
            total_shards,
            committed_rows,
            committed_bytes,
            est_total_rows,
            format!("正在并发传输 ({max_workers} 并发)"),
        );
        self.bump_shards_version();

        // Bounded per-worker channel capacity keeping total memory <= ~48MB
        let per_worker_budget =
            (48 * 1024 * 1024 / max_workers).clamp(2 * 1024 * 1024, 8 * 1024 * 1024);
        let wire_channel_slots = (per_worker_budget / copy_chunk_bytes.max(65536)).clamp(2, 16);

        let sem = Arc::new(Semaphore::new(max_workers));
        let (safe_stop, force_abort) = self.current_tokens();

        let src_col_names: Vec<String> = aligned_src_cols
            .iter()
            .map(|c| c.column_name.clone())
            .collect();
        let tgt_col_names: Vec<String> = aligned_tgt_cols
            .iter()
            .map(|c| c.column_name.clone())
            .collect();

        let mut join_set = tokio::task::JoinSet::new();
        for shard in pending_shards {
            let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
            let me = Arc::clone(self);
            let src_cfg = src_cfg.clone();
            let tgt_cfg = tgt_cfg.clone();
            let src_conn = Arc::clone(&src_conn);
            let tgt_conn = Arc::clone(&tgt_conn);
            let source_schema = source_schema.to_string();
            let source_table = source_table.to_string();
            let target_schema = target_schema.to_string();
            let target_table = target_table.to_string();
            let job_id = job_id.clone();
            let aligned_src_cols = aligned_src_cols.clone();
            let aligned_tgt_cols = aligned_tgt_cols.clone();
            let src_col_names = src_col_names.clone();
            let tgt_col_names = tgt_col_names.clone();
            let aligned_transforms = aligned_transforms.clone();
            let tuning = tuning.clone();
            let safe_stop = safe_stop.clone();
            let force_abort = force_abort.clone();

            join_set.spawn(async move {
                let _permit = permit;
                if safe_stop.is_cancelled() || force_abort.is_cancelled() {
                    return;
                }
                let sid = shard.shard_id;
                let wc = shard.where_clause.clone();
                let _ = me
                    .store
                    .update_shard_status(&job_id, sid, "RUNNING", 0, 0, 0.0, "", "");
                me.bump_shards_version();
                let counters = me.register_active_shard(sid, wc.clone());
                let t0 = Instant::now();
                me.log(&format!("[分片 #{sid}/{total_shards} 启动] WHERE: {wc}"));

                let src_cancel_key = format!("src_{sid}");
                let tgt_cancel_key = format!("tgt_{sid}");

                let shard_res: MigratorResult<(u64, u64)> = match tier {
                    TransferTier::Tier1ServerSideSql => {
                        let raw = tgt_conn.raw_wire_copy().unwrap();
                        let me_c = Arc::clone(&me);
                        let key_c = tgt_cancel_key.clone();
                        raw.execute_server_side_insert_select(
                            &tgt_cfg,
                            &source_schema,
                            &source_table,
                            &src_col_names,
                            &target_schema,
                            &target_table,
                            &tgt_col_names,
                            &wc,
                            force_abort.clone(),
                            Box::new(move |h| me_c.register_cancel_handle(key_c, h)),
                        )
                        .await
                        .map(|rows| (rows, 0))
                    }
                    TransferTier::Tier2ZeroParseWirePipe => {
                        let src_raw = src_conn.raw_wire_copy().unwrap();
                        let tgt_raw = tgt_conn.raw_wire_copy().unwrap();
                        let (tx, rx) = mpsc::channel(wire_channel_slots);

                        let me_s = Arc::clone(&me);
                        let key_s = src_cancel_key.clone();
                        let src_cfg_s = src_cfg.clone();
                        let src_sch_s = source_schema.clone();
                        let src_tbl_s = source_table.clone();
                        let src_cols_s = src_col_names.clone();
                        let wc_s = wc.clone();
                        let fa_s = force_abort.clone();
                        let src_conn_s = Arc::clone(&src_conn);
                        let counters_s = Arc::clone(&counters);

                        // Intermediary proxy updating live telemetry on every chunk
                        let (raw_tx, mut raw_rx) = mpsc::channel::<bytes::Bytes>(wire_channel_slots);
                        let proxy = tokio::spawn(async move {
                            let mut rc = migrator_pipeline::CsvRowCounter::new();
                            while let Some(chunk) = raw_rx.recv().await {
                                let added_r = rc.feed(&chunk);
                                counters_s.add(added_r, chunk.len() as u64);
                                if tx.send(chunk).await.is_err() {
                                    break;
                                }
                            }
                        });

                        let src_fut = tokio::spawn(async move {
                            let r = src_conn_s.raw_wire_copy().unwrap();
                            r.stream_copy_out(
                                &src_cfg_s,
                                &src_sch_s,
                                &src_tbl_s,
                                &src_cols_s,
                                &wc_s,
                                copy_chunk_bytes,
                                raw_tx,
                                fa_s,
                                Box::new(move |h| me_s.register_cancel_handle(key_s, h)),
                            )
                            .await
                        });
                        let _ = src_raw;

                        let me_t = Arc::clone(&me);
                        let key_t = tgt_cancel_key.clone();
                        let tgt_res = tgt_raw
                            .stream_copy_in(
                                &tgt_cfg,
                                &target_schema,
                                &target_table,
                                &tgt_col_names,
                                rx,
                                force_abort.clone(),
                                Box::new(move |h| me_t.register_cancel_handle(key_t, h)),
                            )
                            .await;
                        let _ = proxy.await;
                        let src_res = match src_fut.await {
                            Ok(r) => r,
                            Err(e) => Err(MigratorError::Internal(format!("源读任务崩溃: {e}"))),
                        };

                        match (src_res, tgt_res) {
                            (Ok(sm), Ok(tm)) => Ok((tm.rows.max(sm.rows), tm.bytes.max(sm.bytes))),
                            (Err(e), _) => Err(e),
                            (_, Err(e)) => Err(e),
                        }
                    }
                    TransferTier::Tier3HeterogeneousBatch => {
                        let reader = src_conn
                            .open_batch_reader(
                                &src_cfg,
                                &source_schema,
                                &source_table,
                                &aligned_src_cols,
                                &wc,
                                tuning.batch_size.clamp(256, 16384),
                                force_abort.clone(),
                            )
                            .await;
                        let writer = tgt_conn
                            .open_batch_writer(
                                &tgt_cfg,
                                &target_schema,
                                &target_table,
                                &aligned_tgt_cols,
                                force_abort.clone(),
                            )
                            .await;

                        match (reader, writer) {
                            (Ok(r), Ok(w)) => {
                                let me_reg = Arc::clone(&me);
                                let idx_counter = Arc::new(AtomicU64::new(0));
                                let reg_cb: Arc<dyn Fn(Arc<dyn NativeCancelHandle>) + Send + Sync> =
                                    Arc::new(move |h| {
                                        let n = idx_counter.fetch_add(1, Ordering::Relaxed);
                                        me_reg.register_cancel_handle(format!("t3_{sid}_{n}"), h);
                                    });
                                run_tier3_batch_shard(
                                    r,
                                    w,
                                    aligned_transforms,
                                    tgt_cfg.db_type,
                                    tuning.strip_nul_bytes,
                                    4,
                                    Arc::clone(&counters),
                                    force_abort.clone(),
                                    reg_cb,
                                )
                                .await
                                .map(|m| (m.rows, m.bytes))
                            }
                            (Err(e), _) => Err(e),
                            (_, Err(e)) => Err(e),
                        }
                    }
                };

                me.unregister_cancel_handle(&src_cancel_key);
                me.unregister_cancel_handle(&tgt_cancel_key);
                me.unregister_cancel_handle(&format!("t3_{sid}_0"));
                me.unregister_cancel_handle(&format!("t3_{sid}_1"));

                let dur = t0.elapsed().as_secs_f64();
                match shard_res {
                    Ok((rows_cnt, bytes_cnt)) => {
                        let _ = me.store.update_shard_status(
                            &job_id, sid, "SUCCESS", rows_cnt, bytes_cnt, dur, "", "",
                        );
                        me.complete_active_shard(sid, rows_cnt, bytes_cnt, "已完成");
                        me.bump_shards_version();
                        let mb = bytes_cnt as f64 / (1024.0 * 1024.0);
                        let mb_s = mb / dur.max(0.001);
                        me.log(&format!(
                            "[分片 #{sid}/{total_shards} 完成] 行数: {rows_cnt} | 流量: {mb:.2} MB | 耗时: {dur:.2}s ({mb_s:.2} MB/s)"
                        ));

                        me.wait_for_wal_lag_if_needed(
                            &tgt_conn,
                            &tgt_cfg,
                            tuning.wal_lag_threshold_gb,
                            sid,
                            &safe_stop,
                            &force_abort,
                        )
                        .await;

                        if tuning.shard_sleep_sec > 0.0
                            && !safe_stop.is_cancelled()
                            && !force_abort.is_cancelled()
                        {
                            tokio::time::sleep(Duration::from_secs_f64(tuning.shard_sleep_sec))
                                .await;
                        }
                    }
                    Err(err) => {
                        me.fail_active_shard(sid);
                        if force_abort.is_cancelled() || err.is_force_aborted() {
                            let _ = me.store.update_shard_status(
                                &job_id,
                                sid,
                                "PENDING",
                                0,
                                0,
                                dur,
                                "Aborted by user (rolled back cleanly)",
                                "",
                            );
                            me.log(&format!(
                                "[分片 #{sid}/{total_shards} 已强行中止] 目标库未提交数据已安全回滚，分片状态已恢复为 PENDING！"
                            ));
                        } else {
                            let err_s = err.to_string();
                            let _ = me.store.update_shard_status(
                                &job_id, sid, "FAILED", 0, 0, dur, &err_s, "",
                            );
                            me.log(&format!(
                                "[分片 #{sid}/{total_shards} 失败] 已安全回滚该分片事务! 错误原因: {err_s}"
                            ));
                        }
                        me.bump_shards_version();
                    }
                }
            });
        }

        while join_set.join_next().await.is_some() {}

        // 6. Post-processing when all shards succeeded
        let final_shards = self.store.get_job_shards(&job_id)?;
        let failed_count = final_shards.iter().filter(|s| s.status == "FAILED").count();
        let pending_count = final_shards
            .iter()
            .filter(|s| s.status != "SUCCESS")
            .count();

        if unlogged_active && pending_count == 0 {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                let _ = hooks
                    .try_set_unlogged_mode(tgt_cfg, target_schema, target_table, false, log_cb)
                    .await;
            }
        }

        if pending_count == 0 {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                if tuning.drop_and_rebuild_indexes {
                    if let Some(ref idx_payload) = backed_up_indexes {
                        self.log("[后置处理] 所有分片均已传输成功，开始并行重建目标表约束、索引并执行 ANALYZE...");
                        hooks
                            .rebuild_indexes_and_constraints(tgt_cfg, idx_payload, true, log_cb)
                            .await?;
                    } else {
                        if tuning.disable_autovacuum {
                            let _ = hooks
                                .set_autovacuum(tgt_cfg, target_schema, target_table, true, log_cb)
                                .await;
                        }
                        let _ = hooks
                            .analyze_table(tgt_cfg, target_schema, target_table, log_cb)
                            .await;
                    }
                } else {
                    if tuning.disable_autovacuum {
                        let _ = hooks
                            .set_autovacuum(tgt_cfg, target_schema, target_table, true, log_cb)
                            .await;
                    }
                    let _ = hooks
                        .analyze_table(tgt_cfg, target_schema, target_table, log_cb)
                        .await;
                }
            }
            let snap = self.get_telemetry_snapshot();
            let total_dur = start_wall.elapsed().as_secs_f64();
            let mb = snap.bytes_total as f64 / (1024.0 * 1024.0);
            let summary = format!(
                "同步全部完成！共成功传输 {}/{total_shards} 个分片，累计 {} 行 ({mb:.2} MB)，总耗时 {total_dur:.2}s。",
                snap.completed, snap.rows_total
            );
            self.log(&format!("========== {summary} =========="));
            Ok(summary)
        } else {
            let snap = self.get_telemetry_snapshot();
            let stop_str = if force_abort.is_cancelled() {
                "已立即强行中止并安全回滚当前分片"
            } else {
                "已安全暂停或部分分片未完成"
            };
            let summary = format!(
                "任务{stop_str}：已完成 {}/{total_shards} 个分片 (剩余待传 {pending_count} 个，失败 {failed_count} 个)。下次点击“断点续传”即可接着跑！",
                snap.completed
            );
            self.log(&format!("========== {summary} =========="));
            Ok(summary)
        }
    }

    // =========================================================================
    // JOB 2: LOCAL_BACKUP (Supports PG/DWS Tier 2 Raw COPY + Any Heterogeneous DB Tier 3)
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub async fn run_backup_to_local(
        self: Arc<Self>,
        src_cfg: ResolvedConnectionConfig,
        source_schema: String,
        source_table: String,
        output_dir: String,
        shard_params: ShardParams,
        tuning: TuningParams,
        retry_failed_only: bool,
        force_new_job: bool,
    ) -> MigratorResult<String> {
        let start_wall = Instant::now();
        let res = self
            .run_backup_inner(
                &src_cfg,
                &source_schema,
                &source_table,
                Path::new(&output_dir),
                &shard_params,
                &tuning,
                retry_failed_only,
                force_new_job,
                start_wall,
            )
            .await;

        match res {
            Ok(summary) => {
                let _ = self.store.record_audit_log(
                    &src_cfg.id,
                    &src_cfg.name,
                    src_cfg.env_tag,
                    src_cfg.db_type,
                    "LOCAL_BACKUP",
                    &format!("{source_schema}.{source_table}"),
                    "SUCCESS",
                    start_wall.elapsed().as_millis() as u64,
                    json!({ "output_dir": output_dir, "summary": summary }),
                    "",
                );
                self.finish_job(summary.clone());
                Ok(summary)
            }
            Err(e) => {
                self.log(&format!("[备份任务致命异常] {e}"));
                self.finish_job(format!("备份任务异常中止: {e}"));
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_backup_inner(
        self: &Arc<Self>,
        src_cfg: &ResolvedConnectionConfig,
        source_schema: &str,
        source_table: &str,
        output_dir: &Path,
        shard_params: &ShardParams,
        tuning: &TuningParams,
        retry_failed_only: bool,
        force_new_job: bool,
        start_wall: Instant,
    ) -> MigratorResult<String> {
        std::fs::create_dir_all(output_dir)?;
        let fmt = ArchiveFormat::from_tuning(tuning.archive_format.as_deref(), tuning.gzip_level);
        self.log(&format!(
            "========== 开始单表高速流式备份到本地 ({}): {source_schema}.{source_table} -> {} ==========",
            fmt.label(),
            output_dir.display()
        ));

        let src_conn = self.registry.get(src_cfg.db_type)?;
        let est_total_rows = src_conn
            .inspector()
            .get_table_estimated_rows(src_cfg, source_schema, source_table)
            .await
            .unwrap_or(0);
        let schema_ir = src_conn
            .inspector()
            .inspect_table_schema(src_cfg, source_schema, source_table)
            .await?;
        let manifest_path = write_archive_manifest(output_dir, &schema_ir, fmt)?;
        self.log(&format!(
            "[元数据导出] 表结构、约束与索引 DDL 已导出至: {}",
            manifest_path.display()
        ));

        let where_clauses = self
            .build_shard_where_list(src_cfg, source_schema, source_table, shard_params, true)
            .await?;
        let abs_dir = output_dir.to_string_lossy().to_string();

        let (job_id, shards, _is_resumed) = self.store.find_or_create_job(
            "LOCAL_BACKUP",
            &src_cfg.endpoint_fingerprint(),
            source_schema,
            source_table,
            "local://archive",
            "LOCAL",
            source_table,
            &abs_dir,
            &shard_params.mode,
            &where_clauses,
            force_new_job,
            None,
        )?;

        let pending_shards: Vec<ShardRecord> = shards
            .iter()
            .filter(|s| {
                s.status != "SUCCESS"
                    && (!retry_failed_only || s.status == "FAILED" || s.status == "PENDING")
            })
            .cloned()
            .collect();
        let total_shards = shards.len() as u32;
        let completed_shards = shards.iter().filter(|s| s.status == "SUCCESS").count() as u32;
        let committed_rows: u64 = shards
            .iter()
            .filter(|s| s.status == "SUCCESS")
            .map(|s| s.rows_transferred)
            .sum();
        let committed_bytes: u64 = shards
            .iter()
            .filter(|s| s.status == "SUCCESS")
            .map(|s| s.bytes_transferred)
            .sum();

        let max_workers = tuning.concurrency.clamp(1, 32) as usize;
        let copy_chunk_bytes = (tuning.copy_chunk_kb.max(64) as usize) * 1024;
        let use_raw_copy = src_conn.raw_wire_copy().is_some();

        self.init_telemetry(
            job_id.clone(),
            if use_raw_copy {
                "本地归档 (Tier 2 COPY 流式导出)".into()
            } else {
                "本地归档 (Tier 3 异构批次导出)".into()
            },
            completed_shards,
            total_shards,
            committed_rows,
            committed_bytes,
            est_total_rows,
            format!("正在并发导出分片 ({max_workers} 并发)"),
        );
        self.bump_shards_version();

        let safe_sch = sanitize_filename_segment(source_schema);
        let safe_tbl = sanitize_filename_segment(source_table);
        let col_names: Vec<String> = schema_ir
            .columns
            .iter()
            .map(|c| c.column_name.clone())
            .collect();
        let sem = Arc::new(Semaphore::new(max_workers));
        let (safe_stop, force_abort) = self.current_tokens();

        let mut join_set = tokio::task::JoinSet::new();
        for shard in pending_shards {
            let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
            let me = Arc::clone(self);
            let src_cfg = src_cfg.clone();
            let src_conn = Arc::clone(&src_conn);
            let source_schema = source_schema.to_string();
            let source_table = source_table.to_string();
            let job_id = job_id.clone();
            let out_dir = output_dir.to_path_buf();
            let safe_sch = safe_sch.clone();
            let safe_tbl = safe_tbl.clone();
            let col_names = col_names.clone();
            let cols_meta = schema_ir.columns.clone();
            let tuning = tuning.clone();
            let safe_stop = safe_stop.clone();
            let force_abort = force_abort.clone();

            join_set.spawn(async move {
                let _permit = permit;
                if safe_stop.is_cancelled() || force_abort.is_cancelled() {
                    return;
                }
                let sid = shard.shard_id;
                let wc = shard.where_clause.clone();
                let fname = format!("{safe_sch}_{safe_tbl}_shard_{sid:05}{}", fmt.extension());
                let final_path = out_dir.join(&fname);
                let final_path_str = final_path.to_string_lossy().to_string();

                let _ = me.store.update_shard_status(
                    &job_id,
                    sid,
                    "RUNNING",
                    0,
                    0,
                    0.0,
                    "",
                    &final_path_str,
                );
                me.bump_shards_version();
                let counters = me.register_active_shard(sid, wc.clone());
                let t0 = Instant::now();
                me.log(&format!(
                    "[备份分片 #{sid}/{total_shards} 启动] -> {fname} | WHERE: {wc}"
                ));

                let cancel_key = format!("bk_{sid}");
                let res: MigratorResult<(u64, u64, u64)> = if let Some(raw) =
                    src_conn.raw_wire_copy()
                {
                    let (tx, rx) = mpsc::channel(8);
                    let w_fut = write_raw_bytes_to_archive(
                        rx,
                        final_path.clone(),
                        fmt,
                        Arc::clone(&counters),
                        force_abort.clone(),
                    );
                    let me_c = Arc::clone(&me);
                    let key_c = cancel_key.clone();
                    let r_fut = raw.stream_copy_out(
                        &src_cfg,
                        &source_schema,
                        &source_table,
                        &col_names,
                        &wc,
                        copy_chunk_bytes,
                        tx,
                        force_abort.clone(),
                        Box::new(move |h| me_c.register_cancel_handle(key_c, h)),
                    );
                    let (r_res, w_res) = tokio::join!(r_fut, w_fut);
                    match (r_res, w_res) {
                        (Ok(_), Ok(triple)) => Ok(triple),
                        (Err(e), _) => Err(e),
                        (_, Err(e)) => Err(e),
                    }
                } else {
                    match src_conn
                        .open_batch_reader(
                            &src_cfg,
                            &source_schema,
                            &source_table,
                            &cols_meta,
                            &wc,
                            tuning.batch_size.clamp(256, 16384),
                            force_abort.clone(),
                        )
                        .await
                    {
                        Ok(reader) => {
                            if let Some(h) = reader.cancel_handle() {
                                me.register_cancel_handle(cancel_key.clone(), h);
                            }
                            write_batches_to_archive(
                                reader,
                                final_path.clone(),
                                fmt,
                                Arc::clone(&counters),
                                force_abort.clone(),
                            )
                            .await
                        }
                        Err(e) => Err(e),
                    }
                };

                me.unregister_cancel_handle(&cancel_key);
                let dur = t0.elapsed().as_secs_f64();

                match res {
                    Ok((rows, uncomp_bytes, disk_size)) => {
                        let _ = me.store.update_shard_status(
                            &job_id,
                            sid,
                            "SUCCESS",
                            rows,
                            uncomp_bytes,
                            dur,
                            "",
                            &final_path_str,
                        );
                        me.complete_active_shard(sid, rows, uncomp_bytes, "已备份");
                        me.bump_shards_version();
                        me.log(&format!(
                            "[备份分片 #{sid}/{total_shards} 完成] 行数: {rows} | 原始流量: {:.2} MB -> 落盘: {:.2} MB | 耗时: {dur:.2}s",
                            uncomp_bytes as f64 / (1024.0 * 1024.0),
                            disk_size as f64 / (1024.0 * 1024.0)
                        ));
                    }
                    Err(err) => {
                        me.fail_active_shard(sid);
                        if force_abort.is_cancelled() || err.is_force_aborted() {
                            let _ = me.store.update_shard_status(
                                &job_id,
                                sid,
                                "PENDING",
                                0,
                                0,
                                dur,
                                "Force aborted",
                                &final_path_str,
                            );
                            me.log(&format!(
                                "[备份分片 #{sid}/{total_shards} 已强行中止] 已清理 `.part` 临时文件并重置为 PENDING。"
                            ));
                        } else {
                            let err_s = err.to_string();
                            let _ = me.store.update_shard_status(
                                &job_id,
                                sid,
                                "FAILED",
                                0,
                                0,
                                dur,
                                &err_s,
                                &final_path_str,
                            );
                            me.log(&format!("[备份分片 #{sid}/{total_shards} 失败] {err_s}"));
                        }
                        me.bump_shards_version();
                    }
                }
            });
        }

        while join_set.join_next().await.is_some() {}

        let snap = self.get_telemetry_snapshot();
        let dur = start_wall.elapsed().as_secs_f64();
        let summary = format!(
            "本地分片备份结束：已完成 {}/{total_shards} 个分片，累计导出 {} 行 ({:.2} MB)，总耗时 {dur:.2}s。目录: {}",
            snap.completed,
            snap.rows_total,
            snap.bytes_total as f64 / (1024.0 * 1024.0),
            output_dir.display()
        );
        self.log(&format!("========== {summary} =========="));
        Ok(summary)
    }

    // =========================================================================
    // JOB 3: LOCAL_RESTORE (Supports Restoring to PG/DWS via Tier 2 COPY OR Any DB via Tier 3!)
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub async fn run_restore_from_local(
        self: Arc<Self>,
        tgt_cfg: ResolvedConnectionConfig,
        target_schema: String,
        target_table: String,
        backup_dir: String,
        tuning: TuningParams,
        retry_failed_only: bool,
        force_new_job: bool,
    ) -> MigratorResult<String> {
        let start_wall = Instant::now();
        let log_cb = self.make_log_callback();
        let res = self
            .run_restore_inner(
                &tgt_cfg,
                &target_schema,
                &target_table,
                Path::new(&backup_dir),
                &tuning,
                retry_failed_only,
                force_new_job,
                &log_cb,
                start_wall,
            )
            .await;

        match res {
            Ok(summary) => {
                let _ = self.store.record_audit_log(
                    &tgt_cfg.id,
                    &tgt_cfg.name,
                    tgt_cfg.env_tag,
                    tgt_cfg.db_type,
                    "LOCAL_RESTORE",
                    &format!("{target_schema}.{target_table}"),
                    "SUCCESS",
                    start_wall.elapsed().as_millis() as u64,
                    json!({ "backup_dir": backup_dir, "summary": summary }),
                    "",
                );
                self.finish_job(summary.clone());
                Ok(summary)
            }
            Err(e) => {
                self.log(&format!("[还原任务致命异常] {e}"));
                self.finish_job(format!("还原任务异常中止: {e}"));
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_restore_inner(
        self: &Arc<Self>,
        tgt_cfg: &ResolvedConnectionConfig,
        target_schema: &str,
        target_table: &str,
        backup_dir: &Path,
        tuning: &TuningParams,
        retry_failed_only: bool,
        force_new_job: bool,
        log_cb: &LogCallback,
        start_wall: Instant,
    ) -> MigratorResult<String> {
        enforce_write_guard(tgt_cfg, "LOCAL_RESTORE", tuning.explicit_prod_write_ack)?;

        let shard_files = discover_shard_files(backup_dir)?;
        self.log(&format!(
            "========== 开始本地分片高速还原: {} ({} 个分片) -> {target_schema}.{target_table} ==========",
            backup_dir.display(),
            shard_files.len()
        ));

        let tgt_conn = self.registry.get(tgt_cfg.db_type)?;
        let manifest = load_archive_manifest(backup_dir)?;

        let file_names: Vec<String> = shard_files
            .iter()
            .filter_map(|p| p.file_name().map(|n| n.to_string_lossy().to_string()))
            .collect();
        let abs_dir = backup_dir.to_string_lossy().to_string();

        let (job_id, shards, is_resumed) = self.store.find_or_create_job(
            "LOCAL_RESTORE",
            "local://archive",
            "LOCAL",
            backup_dir
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .as_deref()
                .unwrap_or("backup"),
            &tgt_cfg.endpoint_fingerprint(),
            target_schema,
            target_table,
            &abs_dir,
            "FILE_SHARDS",
            &file_names,
            force_new_job,
            None,
        )?;

        let succ_cnt = shards.iter().filter(|s| s.status == "SUCCESS").count();
        let has_completed_shards = is_resumed && succ_cnt > 0;

        let mut tgt_exists = tgt_conn
            .inspector()
            .table_exists(tgt_cfg, target_schema, target_table)
            .await?;
        let pre_action = TargetPreAction::parse_loose(&tuning.target_pre_action);
        if tgt_exists && !has_completed_shards && pre_action != TargetPreAction::Append {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                hooks
                    .execute_pre_action(tgt_cfg, target_schema, target_table, pre_action, log_cb)
                    .await?;
                if pre_action == TargetPreAction::DropCreate {
                    tgt_exists = false;
                }
            }
        }

        let mut restore_cols_meta: Vec<ColumnMetadata> = Vec::new();
        let mut restore_src_dialect = DbKind::Pg;

        if let Some(ref m) = manifest {
            restore_src_dialect = m.source_dialect;
            if !tgt_exists && !m.columns.is_empty() {
                if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                    let ddl_cols: Vec<ColumnMetadata> = m
                        .columns
                        .iter()
                        .map(|c| {
                            let mapped =
                                map_type_to_target(m.source_dialect, &c.data_type, tgt_cfg.db_type);
                            ColumnMetadata {
                                column_name: c.column_name.clone(),
                                data_type: mapped.target_sql_type,
                                canonical_type: Some(mapped.canonical),
                                not_null: c.not_null,
                                column_default: None,
                                comment: c.comment.clone(),
                            }
                        })
                        .collect();
                    let spec = TargetTableDdlSpec {
                        schema: target_schema.to_string(),
                        table: target_table.to_string(),
                        columns: ddl_cols,
                        dist_key_hint: (!m.dist_key.is_empty()).then(|| m.dist_key.clone()),
                        pk_columns: if m.pk_col.is_empty() {
                            vec![]
                        } else {
                            vec![m.pk_col.clone()]
                        },
                        orientation: None,
                    };
                    hooks
                        .ensure_schema_and_create_table(tgt_cfg, &spec, log_cb)
                        .await?;
                }
            }
            let tgt_ir = tgt_conn
                .inspector()
                .inspect_table_schema(tgt_cfg, target_schema, target_table)
                .await?;
            let tgt_lower: HashMap<String, ColumnMetadata> = tgt_ir
                .columns
                .into_iter()
                .map(|c| (c.column_name.trim().to_lowercase(), c))
                .collect();
            for mc in &m.columns {
                if let Some(tc) = tgt_lower.get(&mc.column_name.trim().to_lowercase()) {
                    restore_cols_meta.push(tc.clone());
                } else {
                    restore_cols_meta.push(mc.clone());
                }
            }
        } else {
            let tgt_ir = tgt_conn
                .inspector()
                .inspect_table_schema(tgt_cfg, target_schema, target_table)
                .await?;
            restore_cols_meta = tgt_ir.columns;
        }

        let mut backed_up_indexes = None;
        if let Some(hooks) = tgt_conn.lifecycle_hooks() {
            if tuning.drop_and_rebuild_indexes {
                let current_idx = hooks
                    .fetch_indexes_and_constraints(tgt_cfg, target_schema, target_table)
                    .await?;
                let merged = self
                    .store
                    .merge_and_save_index_backup(&tgt_cfg.endpoint_fingerprint(), &current_idx)?;
                if !merged.constraints.is_empty() || !merged.indexes.is_empty() {
                    backed_up_indexes = Some(merged);
                }
                if !current_idx.constraints.is_empty() || !current_idx.indexes.is_empty() {
                    hooks
                        .drop_indexes_and_constraints(tgt_cfg, &current_idx, log_cb)
                        .await?;
                }
            }
            if tuning.disable_autovacuum {
                let _ = hooks
                    .set_autovacuum(tgt_cfg, target_schema, target_table, false, log_cb)
                    .await;
            }
        }

        let mut unlogged_active = false;
        if tuning.try_unlogged {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                unlogged_active = hooks
                    .try_set_unlogged_mode(tgt_cfg, target_schema, target_table, true, log_cb)
                    .await
                    .unwrap_or(false);
            }
        }

        let pending_shards: Vec<ShardRecord> = shards
            .iter()
            .filter(|s| {
                s.status != "SUCCESS"
                    && (!retry_failed_only || s.status == "FAILED" || s.status == "PENDING")
            })
            .cloned()
            .collect();
        let total_shards = shards.len() as u32;
        let completed_shards = succ_cnt as u32;
        let committed_rows: u64 = shards
            .iter()
            .filter(|s| s.status == "SUCCESS")
            .map(|s| s.rows_transferred)
            .sum();
        let committed_bytes: u64 = shards
            .iter()
            .filter(|s| s.status == "SUCCESS")
            .map(|s| s.bytes_transferred)
            .sum();

        let max_workers = tuning.concurrency.clamp(1, 32) as usize;
        let copy_chunk_bytes = (tuning.copy_chunk_kb.max(64) as usize) * 1024;
        let use_raw_copy_in = tgt_conn.raw_wire_copy().is_some();

        self.init_telemetry(
            job_id.clone(),
            if use_raw_copy_in {
                "本地还原 (Tier 2 COPY 流式写入)".into()
            } else {
                "本地还原 (Tier 3 异构批次写入)".into()
            },
            completed_shards,
            total_shards,
            committed_rows,
            committed_bytes,
            0,
            format!("正在并发流式还原 ({max_workers} 并发)"),
        );
        self.bump_shards_version();

        let col_names: Vec<String> = restore_cols_meta
            .iter()
            .map(|c| c.column_name.clone())
            .collect();
        let sem = Arc::new(Semaphore::new(max_workers));
        let (safe_stop, force_abort) = self.current_tokens();

        let mut join_set = tokio::task::JoinSet::new();
        for shard in pending_shards {
            let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
            let me = Arc::clone(self);
            let tgt_cfg = tgt_cfg.clone();
            let tgt_conn = Arc::clone(&tgt_conn);
            let target_schema = target_schema.to_string();
            let target_table = target_table.to_string();
            let job_id = job_id.clone();
            let b_dir = backup_dir.to_path_buf();
            let col_names = col_names.clone();
            let cols_meta = restore_cols_meta.clone();
            let tuning = tuning.clone();
            let safe_stop = safe_stop.clone();
            let force_abort = force_abort.clone();

            join_set.spawn(async move {
                let _permit = permit;
                if safe_stop.is_cancelled() || force_abort.is_cancelled() {
                    return;
                }
                let sid = shard.shard_id;
                let fname = Path::new(&shard.where_clause)
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_else(|| shard.where_clause.clone());
                let file_path = b_dir.join(&fname);
                let fp_str = file_path.to_string_lossy().to_string();

                let _ = me
                    .store
                    .update_shard_status(&job_id, sid, "RUNNING", 0, 0, 0.0, "", &fp_str);
                me.bump_shards_version();
                let counters = me.register_active_shard(sid, fname.clone());
                let t0 = Instant::now();
                me.log(&format!(
                    "[还原分片 #{sid}/{total_shards} 启动] 正在流式导入: {fname}"
                ));

                let cancel_key = format!("rs_{sid}");
                let res: MigratorResult<(u64, u64)> = if let Some(raw) = tgt_conn.raw_wire_copy() {
                    let (tx, rx) = mpsc::channel(8);
                    let r_fut = stream_archive_to_raw_bytes(
                        file_path.clone(),
                        copy_chunk_bytes,
                        tx,
                        Arc::clone(&counters),
                        force_abort.clone(),
                    );
                    let me_c = Arc::clone(&me);
                    let key_c = cancel_key.clone();
                    let w_fut = raw.stream_copy_in(
                        &tgt_cfg,
                        &target_schema,
                        &target_table,
                        &col_names,
                        rx,
                        force_abort.clone(),
                        Box::new(move |h| me_c.register_cancel_handle(key_c, h)),
                    );
                    let (r_res, w_res) = tokio::join!(r_fut, w_fut);
                    match (r_res, w_res) {
                        (Ok((rr, rb)), Ok(tm)) => Ok((tm.rows.max(rr), tm.bytes.max(rb))),
                        (Err(e), _) => Err(e),
                        (_, Err(e)) => Err(e),
                    }
                } else {
                    match tgt_conn
                        .open_batch_writer(
                            &tgt_cfg,
                            &target_schema,
                            &target_table,
                            &cols_meta,
                            force_abort.clone(),
                        )
                        .await
                    {
                        Ok(writer) => {
                            if let Some(h) = writer.cancel_handle() {
                                me.register_cancel_handle(cancel_key.clone(), h);
                            }
                            restore_archive_via_batches(
                                file_path.clone(),
                                cols_meta,
                                restore_src_dialect,
                                tuning.batch_size.clamp(256, 16384),
                                writer,
                                Arc::clone(&counters),
                                force_abort.clone(),
                            )
                            .await
                        }
                        Err(e) => Err(e),
                    }
                };

                me.unregister_cancel_handle(&cancel_key);
                let dur = t0.elapsed().as_secs_f64();

                match res {
                    Ok((rows, bytes)) => {
                        let _ = me.store.update_shard_status(
                            &job_id, sid, "SUCCESS", rows, bytes, dur, "", &fp_str,
                        );
                        me.complete_active_shard(sid, rows, bytes, "已还原");
                        me.bump_shards_version();
                        me.log(&format!(
                            "[还原分片 #{sid}/{total_shards} 完成] 行数: {rows} | 流量: {:.2} MB | 耗时: {dur:.2}s",
                            bytes as f64 / (1024.0 * 1024.0)
                        ));
                        me.wait_for_wal_lag_if_needed(
                            &tgt_conn,
                            &tgt_cfg,
                            tuning.wal_lag_threshold_gb,
                            sid,
                            &safe_stop,
                            &force_abort,
                        )
                        .await;
                    }
                    Err(err) => {
                        me.fail_active_shard(sid);
                        if force_abort.is_cancelled() || err.is_force_aborted() {
                            let _ = me.store.update_shard_status(
                                &job_id,
                                sid,
                                "PENDING",
                                0,
                                0,
                                dur,
                                "Force aborted",
                                &fp_str,
                            );
                            me.log(&format!(
                                "[还原分片 #{sid}/{total_shards} 已强行中止] 目标库未提交数据已安全回滚，重置为 PENDING。"
                            ));
                        } else {
                            let err_s = err.to_string();
                            let _ = me.store.update_shard_status(
                                &job_id, sid, "FAILED", 0, 0, dur, &err_s, &fp_str,
                            );
                            me.log(&format!("[还原分片 #{sid}/{total_shards} 失败] {err_s}"));
                        }
                        me.bump_shards_version();
                    }
                }
            });
        }

        while join_set.join_next().await.is_some() {}

        let final_shards = self.store.get_job_shards(&job_id)?;
        let pending_count = final_shards
            .iter()
            .filter(|s| s.status != "SUCCESS")
            .count();

        if unlogged_active && pending_count == 0 {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                let _ = hooks
                    .try_set_unlogged_mode(tgt_cfg, target_schema, target_table, false, log_cb)
                    .await;
            }
        }
        if pending_count == 0 {
            if let Some(hooks) = tgt_conn.lifecycle_hooks() {
                if tuning.drop_and_rebuild_indexes {
                    if let Some(ref idx_payload) = backed_up_indexes {
                        self.log(
                            "[后置处理] 所有本地分片导入完成，正在并行重建目标表索引与统计信息...",
                        );
                        let _ = hooks
                            .rebuild_indexes_and_constraints(tgt_cfg, idx_payload, true, log_cb)
                            .await;
                    }
                } else if tuning.disable_autovacuum {
                    let _ = hooks
                        .set_autovacuum(tgt_cfg, target_schema, target_table, true, log_cb)
                        .await;
                }
            }
        }

        let snap = self.get_telemetry_snapshot();
        let dur = start_wall.elapsed().as_secs_f64();
        let summary = format!(
            "本地备份还原结束：已完成 {}/{total_shards} 个分片，累计导入 {} 行 ({:.2} MB)，总耗时 {dur:.2}s。",
            snap.completed,
            snap.rows_total,
            snap.bytes_total as f64 / (1024.0 * 1024.0)
        );
        self.log(&format!("========== {summary} =========="));
        Ok(summary)
    }

    // =========================================================================
    // Cross-DB Data Reconciliation (COUNT + Financial SUM Verification)
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub async fn run_reconciliation(
        &self,
        src_cfg: &ResolvedConnectionConfig,
        tgt_cfg: &ResolvedConnectionConfig,
        source_schema: &str,
        source_table: &str,
        target_schema: &str,
        target_table: &str,
        where_filter: &str,
        sum_columns: &[String],
    ) -> MigratorResult<ReconciliationReport> {
        let t0 = Instant::now();
        let src_conn = self.registry.get(src_cfg.db_type)?;
        let tgt_conn = self.registry.get(tgt_cfg.db_type)?;

        let (src_stats, tgt_stats) = tokio::try_join!(
            src_conn.inspector().query_reconciliation_stats(
                src_cfg,
                source_schema,
                source_table,
                where_filter,
                sum_columns
            ),
            tgt_conn.inspector().query_reconciliation_stats(
                tgt_cfg,
                target_schema,
                target_table,
                where_filter,
                sum_columns
            ),
        )?;

        let mut metric_keys = vec!["ROW_COUNT".to_string()];
        for c in sum_columns {
            metric_keys.push(format!("SUM({c})"));
        }

        let mut metrics = Vec::with_capacity(metric_keys.len());
        let mut all_matched = true;
        for key in metric_keys {
            let sv = src_stats.get(&key).cloned().unwrap_or_else(|| "0".into());
            let tv = tgt_stats.get(&key).cloned().unwrap_or_else(|| "0".into());
            let (diff, matched) = compare_numeric_strings(&sv, &tv);
            if !matched {
                all_matched = false;
            }
            metrics.push(ReconciliationMetric {
                metric_name: key,
                source_value: sv,
                target_value: tv,
                diff_value: diff,
                matched,
            });
        }

        let dur_ms = t0.elapsed().as_millis() as u64;
        let _ = self.store.record_audit_log(
            &tgt_cfg.id,
            &tgt_cfg.name,
            tgt_cfg.env_tag,
            tgt_cfg.db_type,
            "DATA_RECON",
            &format!("{source_schema}.{source_table} == {target_schema}.{target_table}"),
            if all_matched { "MATCHED" } else { "MISMATCH" },
            dur_ms,
            json!({ "where_filter": where_filter, "metrics": metrics }),
            "",
        );

        Ok(ReconciliationReport {
            source_table: format!("{source_schema}.{source_table}"),
            target_table: format!("{target_schema}.{target_table}"),
            where_filter: where_filter.to_string(),
            all_matched,
            metrics,
            duration_ms: dur_ms,
        })
    }
}

fn compare_numeric_strings(a: &str, b: &str) -> (String, bool) {
    if let (Ok(da), Ok(db)) = (Decimal::from_str(a.trim()), Decimal::from_str(b.trim())) {
        let diff = (da - db).normalize();
        return (diff.to_string(), diff.is_zero());
    }
    let matched = a.trim() == b.trim();
    (if matched { "0".into() } else { "DIFF".into() }, matched)
}

fn align_columns(
    src_cols: &[ColumnMetadata],
    tgt_cols: &[ColumnMetadata],
    custom_mappings: Option<&[ColumnMappingSpec]>,
    log: &LogCallback,
) -> MigratorResult<(
    Vec<ColumnMetadata>,
    Vec<ColumnMetadata>,
    Vec<ColumnTransform>,
)> {
    let src_map: HashMap<String, ColumnMetadata> = src_cols
        .iter()
        .map(|c| (c.column_name.trim().to_lowercase(), c.clone()))
        .collect();
    let tgt_exact: HashMap<&str, ColumnMetadata> = tgt_cols
        .iter()
        .map(|c| (c.column_name.as_str(), c.clone()))
        .collect();
    let tgt_lower: HashMap<String, ColumnMetadata> = tgt_cols
        .iter()
        .map(|c| (c.column_name.trim().to_lowercase(), c.clone()))
        .collect();

    if let Some(custom) = custom_mappings {
        if !custom.is_empty() {
            let mut out_s = Vec::new();
            let mut out_t = Vec::new();
            let mut out_tf = Vec::new();
            for m in custom {
                if let (Some(sc), Some(tc)) = (
                    src_map.get(&m.source_col.trim().to_lowercase()),
                    tgt_lower.get(&m.target_col.trim().to_lowercase()),
                ) {
                    out_s.push(sc.clone());
                    out_t.push(tc.clone());
                    out_tf.push(m.transform.clone());
                }
            }
            if !out_s.is_empty() {
                log(&format!(
                    "[字段映射] 已应用用户勾选的 {} 个映射列。",
                    out_s.len()
                ));
                return Ok((out_s, out_t, out_tf));
            }
        }
    }

    let mut out_s = Vec::new();
    let mut out_t = Vec::new();
    let mut out_tf = Vec::new();
    let mut skipped = Vec::new();

    for scol in src_cols {
        if let Some(tc) = tgt_exact.get(scol.column_name.as_str()) {
            out_s.push(scol.clone());
            out_t.push(tc.clone());
            out_tf.push(ColumnTransform::None);
        } else if let Some(tc) = tgt_lower.get(&scol.column_name.trim().to_lowercase()) {
            log(&format!(
                "[列名大小写自动对齐] 源表列 `{}` 已自动映射至目标表列 `{}`",
                scol.column_name, tc.column_name
            ));
            out_s.push(scol.clone());
            out_t.push(tc.clone());
            out_tf.push(ColumnTransform::None);
        } else {
            skipped.push(scol.column_name.clone());
        }
    }

    if out_s.is_empty() {
        return Err(MigratorError::Validation(
            "源表与目标表没有任何共同列名！".into(),
        ));
    }
    if !skipped.is_empty() {
        log(&format!(
            "[列差异智能过滤] 源表有 {} 个列不在目标表中，已自动跳过: {:?}",
            skipped.len(),
            skipped
        ));
    }
    log(&format!(
        "[列对齐完成] 源表与目标表已精准对齐 {} 个共同列。",
        out_s.len()
    ));
    Ok((out_s, out_t, out_tf))
}
