//! Local 127.0.0.1 BFF HTTP Server built with Axum + `rust-embed`.
//! Enforces HttpOnly/SameSite=Strict session cookies, constant-time HMAC-SHA256 CSRF validation,
//! strict CSP & security headers, sliding-window rate limits, 2MB JSON limits, and path-traversal guards.

pub mod security;

use crate::security::{load_or_generate_secret, LocalSessionManager, SESSION_COOKIE_NAME};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, COOKIE, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use connector_local_file::validate_local_dir;
use futures::stream::Stream;
use migrator_model::{
    ColumnMappingSpec, ColumnTransform, ConnectionRef, DbKind, JobMode, MigratorError,
    SaveConnectionRequest, ShardParams, TuningParams,
};
use migrator_orchestrator::MigrationOrchestrator;
use migrator_spi::{enforce_write_guard, ConnectorRegistry};
use migrator_store::StateStore;
use migrator_type_system::{build_visual_mapping, compute_schema_diff};
use rust_embed::RustEmbed;
use serde::Deserialize;
use serde_json::{json, Value};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::TcpListener;

/// Optional host desktop bridge implemented by the Tauri v2 desktop shell.
/// Headless CLI / browser mode leaves this as `None`.
#[async_trait::async_trait]
pub trait DesktopBridge: Send + Sync {
    /// Open native OS folder picker dialog. Returns `Ok(None)` if cancelled.
    async fn pick_directory(&self, initial_dir: Option<PathBuf>)
        -> Result<Option<PathBuf>, String>;

    /// Open native OS file picker dialog for SQLite database files.
    async fn pick_sqlite_file(
        &self,
        initial_dir: Option<PathBuf>,
    ) -> Result<Option<PathBuf>, String>;

    /// Open a local directory in the OS native file manager (Finder / Explorer / File Manager).
    async fn open_in_file_manager(&self, path: PathBuf) -> Result<(), String>;

    /// Optional user-friendly default backup directory for desktop installations.
    fn default_backup_dir(&self) -> Option<PathBuf> {
        None
    }
}

#[derive(RustEmbed)]
#[folder = "../../web"]
struct EmbeddedWebAssets;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<StateStore>,
    pub registry: Arc<ConnectorRegistry>,
    pub orchestrator: Arc<MigrationOrchestrator>,
    pub session_mgr: Arc<LocalSessionManager>,
    pub desktop_bridge: Option<Arc<dyn DesktopBridge>>,
}

impl AppState {
    pub fn new(store: Arc<StateStore>, registry: Arc<ConnectorRegistry>) -> Self {
        let secret = load_or_generate_secret(store.app_dir());
        let orchestrator = MigrationOrchestrator::new(Arc::clone(&store), Arc::clone(&registry));
        orchestrator.log("Hetero DB Migrator (Rust) 本地工作台已就绪。");
        Self {
            store,
            registry,
            orchestrator,
            session_mgr: Arc::new(LocalSessionManager::new(secret)),
            desktop_bridge: None,
        }
    }

    pub fn with_desktop_bridge(mut self, bridge: Arc<dyn DesktopBridge>) -> Self {
        self.desktop_bridge = Some(bridge);
        self
    }
}

/// Build the full Axum Router (reusable both for live TCP serving and in-process `tower::oneshot` tests).
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/api/bootstrap", get(handle_bootstrap))
        .route("/api/dialects", get(handle_dialects))
        .route("/api/connections", get(handle_list_connections))
        .route("/api/telemetry", get(handle_telemetry))
        .route("/api/audit_logs", get(handle_audit_logs))
        .route("/api/events", get(handle_sse_events))
        .route("/api/connections/save", post(handle_save_connection))
        .route("/api/connections/delete", post(handle_delete_connection))
        .route("/api/connections/test", post(handle_test_connection))
        .route("/api/connections/probe_pair", post(handle_probe_pair))
        .route("/api/metadata/tables", post(handle_list_tables))
        .route("/api/metadata/column_mapping", post(handle_column_mapping))
        .route("/api/metadata/schema_diff", post(handle_schema_diff))
        .route("/api/sharding/preview", post(handle_sharding_preview))
        .route("/api/jobs/start", post(handle_start_job))
        .route("/api/jobs/stop", post(handle_stop_job))
        .route("/api/jobs/clear_logs", post(handle_clear_logs))
        .route("/api/jobs/gc", post(handle_gc))
        .route("/api/jobs/restore_indexes", post(handle_restore_indexes))
        .route("/api/reconcile", post(handle_reconcile))
        .route("/api/radar/query", post(handle_radar_query))
        .route("/api/radar/cancel_pid", post(handle_radar_cancel))
        .route("/api/session/save", post(handle_save_session))
        .route("/api/system/pick_directory", post(handle_pick_directory))
        .route(
            "/api/system/pick_sqlite_file",
            post(handle_pick_sqlite_file),
        )
        .route("/api/system/open_path", post(handle_open_path))
        .fallback(get(handle_static_asset))
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            security_middleware,
        ))
        .with_state(state)
}

/// Bind strictly to `127.0.0.1:{port}` (`port = 0` allocates an OS free port).
pub async fn bind_local_server(
    port: u16,
    state: AppState,
) -> std::io::Result<(TcpListener, SocketAddr, Router)> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    let router = build_router(state);
    Ok((listener, local_addr, router))
}

// ============================================================================
// Security Middleware: Rate Limit + Session Cookie + CSRF + Strict CSP Headers
// ============================================================================

async fn security_middleware(
    State(state): State<AppState>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let is_api = path.starts_with("/api/");

    let (max_req, key) = if method == axum::http::Method::POST {
        (80usize, format!("POST:{path}"))
    } else {
        (240usize, format!("GET:{path}"))
    };
    if !state.session_mgr.check_rate_limit(&key, max_req, 10.0) {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "请求过于频繁，请稍后再试",
            None,
        );
    }

    let cookie_hdr = req
        .headers()
        .get(COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let incoming_sid = extract_cookie(cookie_hdr, SESSION_COOKIE_NAME);
    let (sid, is_new) = if let Some(s) = incoming_sid {
        if state.session_mgr.validate_session(&s) {
            (s, false)
        } else {
            (state.session_mgr.create_session(), true)
        }
    } else {
        (state.session_mgr.create_session(), true)
    };

    if method == axum::http::Method::POST {
        let csrf_hdr = req
            .headers()
            .get("X-CSRF-Token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if is_new || !state.session_mgr.verify_csrf_token(&sid, csrf_hdr) {
            return json_error(
                StatusCode::FORBIDDEN,
                "安全会话已过期或 CSRF 校验未通过，请刷新页面",
                if is_new { Some(sid) } else { None },
            );
        }
    }

    req.extensions_mut()
        .insert(SessionContext { sid: sid.clone() });
    let mut resp = next.run(req).await;

    attach_security_headers(
        resp.headers_mut(),
        is_api,
        if is_new { Some(&sid) } else { None },
    );
    resp
}

#[derive(Clone)]
struct SessionContext {
    sid: String,
}

fn extract_cookie(header: &str, name: &str) -> Option<String> {
    for part in header.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim() == name {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}

fn attach_security_headers(headers: &mut HeaderMap, is_api: bool, new_sid: Option<&str>) {
    let csp = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'";
    headers.insert("Content-Security-Policy", HeaderValue::from_static(csp));
    headers.insert(
        "X-Content-Type-Options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert("X-Frame-Options", HeaderValue::from_static("DENY"));
    headers.insert(
        "Permissions-Policy",
        HeaderValue::from_static("camera=(), microphone=(), geolocation=()"),
    );
    if is_api {
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("no-store, no-cache, must-revalidate"),
        );
    } else {
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    if let Some(sid) = new_sid {
        if let Ok(val) = HeaderValue::from_str(&format!(
            "{SESSION_COOKIE_NAME}={sid}; HttpOnly; SameSite=Strict; Path=/; Max-Age=43200"
        )) {
            headers.insert(SET_COOKIE, val);
        }
    }
}

fn json_ok(val: Value) -> Response {
    (StatusCode::OK, Json(val)).into_response()
}

fn json_error(status: StatusCode, msg: &str, set_sid: Option<String>) -> Response {
    let mut resp = (status, Json(json!({ "ok": false, "error": msg }))).into_response();
    attach_security_headers(resp.headers_mut(), true, set_sid.as_deref());
    resp
}

fn map_err_response(err: MigratorError) -> Response {
    let status = match &err {
        MigratorError::ReadOnlyGuardBlocked { .. } | MigratorError::Security(_) => {
            StatusCode::FORBIDDEN
        }
        MigratorError::NotFound(_) => StatusCode::NOT_FOUND,
        MigratorError::Conflict(_) => StatusCode::CONFLICT,
        _ => StatusCode::BAD_REQUEST,
    };
    json_error(status, &err.to_string(), None)
}

// ============================================================================
// GET Endpoints
// ============================================================================

async fn handle_bootstrap(
    State(state): State<AppState>,
    axum::Extension(sess): axum::Extension<SessionContext>,
) -> Response {
    let csrf_token = state.session_mgr.derive_csrf_token(&sess.sid);
    let conns = state.store.list_connections().unwrap_or_default();
    let ui_session = state.store.load_ui_session().unwrap_or_else(|_| json!({}));
    let snap = state.orchestrator.get_telemetry_snapshot();
    let (log_seq, logs) = state.orchestrator.get_logs_since(0);
    let (job_meta, shards) = state
        .store
        .get_latest_job_shards()
        .unwrap_or((None, Vec::new()));
    let default_backup = state
        .desktop_bridge
        .as_ref()
        .and_then(|b| b.default_backup_dir())
        .unwrap_or_else(|| state.store.app_dir().join("backups"));

    json_ok(json!({
        "ok": true,
        "csrf_token": csrf_token,
        "desktop_mode": state.desktop_bridge.is_some(),
        "app_version": env!("CARGO_PKG_VERSION"),
        "cpu_count": num_cpus::get().max(2),
        "default_backup_dir": default_backup.to_string_lossy(),
        "dialects": state.registry.list_capabilities(),
        "connections": conns,
        "session": ui_session,
        "telemetry": snap,
        "logs": logs,
        "log_seq": log_seq,
        "shards_version": state.orchestrator.shards_version(),
        "job_meta": job_meta,
        "shards": shards,
    }))
}

async fn handle_dialects(State(state): State<AppState>) -> Response {
    json_ok(json!({
        "ok": true,
        "dialects": state.registry.list_capabilities(),
    }))
}

async fn handle_list_connections(State(state): State<AppState>) -> Response {
    match state.store.list_connections() {
        Ok(conns) => json_ok(json!({ "ok": true, "connections": conns })),
        Err(e) => map_err_response(e),
    }
}

#[derive(Deserialize)]
struct TelemetryQuery {
    #[serde(default)]
    since_log: u64,
    #[serde(default)]
    shards_version: u64,
}

async fn handle_telemetry(
    State(state): State<AppState>,
    Query(q): Query<TelemetryQuery>,
) -> Response {
    let snap = state.orchestrator.get_telemetry_snapshot();
    let (log_seq, logs) = state.orchestrator.get_logs_since(q.since_log);
    let curr_ver = state.orchestrator.shards_version();

    let mut resp = json!({
        "ok": true,
        "telemetry": snap,
        "logs": logs,
        "log_seq": log_seq,
        "shards_version": curr_ver,
    });

    if q.shards_version != curr_ver {
        let shards = if !snap.job_id.is_empty() {
            state.store.get_job_shards(&snap.job_id).unwrap_or_default()
        } else {
            state
                .store
                .get_latest_job_shards()
                .map(|(_, s)| s)
                .unwrap_or_default()
        };
        resp["shards"] = json!(shards);
    }

    json_ok(resp)
}

#[derive(Deserialize)]
struct AuditQuery {
    #[serde(default = "default_audit_limit")]
    limit: usize,
}
fn default_audit_limit() -> usize {
    100
}

async fn handle_audit_logs(State(state): State<AppState>, Query(q): Query<AuditQuery>) -> Response {
    match state.store.list_audit_logs(q.limit.clamp(1, 500)) {
        Ok(logs) => json_ok(json!({ "ok": true, "audit_logs": logs })),
        Err(e) => map_err_response(e),
    }
}

async fn handle_sse_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut rx = state.orchestrator.subscribe_events();
    let stream = async_stream_from_broadcast(async move { rx.recv().await }, state);
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn async_stream_from_broadcast(
    _first: impl std::future::Future<Output = Result<String, tokio::sync::broadcast::error::RecvError>>,
    state: AppState,
) -> impl Stream<Item = Result<Event, Infallible>> {
    let rx = state.orchestrator.subscribe_events();
    futures::stream::unfold(rx, |mut rx| async move {
        match rx.recv().await {
            Ok(ev) => Some((Ok(Event::default().data(ev)), rx)),
            Err(_) => None,
        }
    })
}

async fn handle_static_asset(uri: axum::http::Uri) -> Response {
    let raw = uri.path().trim_start_matches('/');
    let rel = if raw.is_empty() { "index.html" } else { raw };

    if rel.contains("..") || rel.contains('\\') {
        return json_error(StatusCode::NOT_FOUND, "资源不存在", None);
    }

    match EmbeddedWebAssets::get(rel) {
        Some(file) => {
            let mime = mime_guess::from_path(rel)
                .first_or_octet_stream()
                .to_string();
            let ctype = if rel.ends_with(".html") {
                "text/html; charset=utf-8".to_string()
            } else if rel.ends_with(".js") {
                "application/javascript; charset=utf-8".to_string()
            } else if rel.ends_with(".css") {
                "text/css; charset=utf-8".to_string()
            } else {
                mime
            };
            let mut resp = Response::new(Body::from(file.data.into_owned()));
            *resp.status_mut() = StatusCode::OK;
            if let Ok(hv) = HeaderValue::from_str(&ctype) {
                resp.headers_mut().insert(CONTENT_TYPE, hv);
            }
            resp
        }
        None => json_error(StatusCode::NOT_FOUND, "资源不存在", None),
    }
}

// ============================================================================
// POST Endpoints
// ============================================================================

async fn handle_save_connection(
    State(state): State<AppState>,
    Json(payload): Json<SaveConnectionRequest>,
) -> Response {
    match state.store.save_connection(&payload) {
        Ok(saved) => {
            let conns = state.store.list_connections().unwrap_or_default();
            json_ok(json!({ "ok": true, "connection": saved, "connections": conns }))
        }
        Err(e) => map_err_response(e),
    }
}

#[derive(Deserialize)]
struct DeleteConnReq {
    id: String,
}

async fn handle_delete_connection(
    State(state): State<AppState>,
    Json(payload): Json<DeleteConnReq>,
) -> Response {
    if payload.id.trim().is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "缺少要删除的连接 ID", None);
    }
    match state.store.delete_connection(&payload.id) {
        Ok(_) => {
            let conns = state.store.list_connections().unwrap_or_default();
            json_ok(json!({ "ok": true, "connections": conns }))
        }
        Err(e) => map_err_response(e),
    }
}

async fn handle_test_connection(
    State(state): State<AppState>,
    Json(payload): Json<ConnectionRef>,
) -> Response {
    let cfg = match state.store.resolve_connection_ref(&payload) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    if cfg.db_type != DbKind::Sqlite && (cfg.host.is_empty() || cfg.dbname.is_empty()) {
        return json_error(
            StatusCode::BAD_REQUEST,
            "请填写完整的主机地址与数据库名",
            None,
        );
    }
    let conn = match state.registry.get(cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };

    let test = match conn.test_connection(&cfg).await {
        Ok(r) => r,
        Err(e) => return map_err_response(e),
    };
    let schemas = conn
        .inspector()
        .list_schemas(&cfg)
        .await
        .unwrap_or_else(|_| vec!["public".into()]);
    let cap = conn.probe_capacity(&cfg).await.unwrap_or_default();

    state.orchestrator.log(&format!(
        "[连接测试成功] {} ({}) | 共 {} 个 Schema",
        cfg.display_label(),
        test.detected_type.as_str(),
        schemas.len()
    ));

    json_ok(json!({
        "ok": true,
        "version": test.version,
        "detected_type": test.detected_type,
        "schemas": schemas,
        "capacity": cap,
    }))
}

#[derive(Deserialize)]
struct ProbePairReq {
    #[serde(default)]
    source: ConnectionRef,
    #[serde(default)]
    target: ConnectionRef,
    #[serde(default = "default_true_b")]
    prefer_server_side_sql: bool,
}
fn default_true_b() -> bool {
    true
}

async fn handle_probe_pair(
    State(state): State<AppState>,
    Json(payload): Json<ProbePairReq>,
) -> Response {
    let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_conn = match state.registry.get(src_cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_conn = match state.registry.get(tgt_cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };

    let src_cap = match src_conn.probe_capacity(&src_cfg).await {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_schemas = src_conn
        .inspector()
        .list_schemas(&src_cfg)
        .await
        .unwrap_or_default();
    let tgt_cap = match tgt_conn.probe_capacity(&tgt_cfg).await {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_schemas = tgt_conn
        .inspector()
        .list_schemas(&tgt_cfg)
        .await
        .unwrap_or_default();

    let is_same = src_cfg.is_same_instance(&tgt_cfg) && payload.prefer_server_side_sql;
    let rec =
        MigrationOrchestrator::calculate_smart_tuning_recommendation(&src_cap, &tgt_cap, is_same);
    state.orchestrator.log(&format!(
        "[容量评估完成] 推荐并发={} 线程, 推荐分片={} 批",
        rec.recommended_concurrency, rec.recommended_shards
    ));

    json_ok(json!({
        "ok": true,
        "src_cap": src_cap,
        "tgt_cap": tgt_cap,
        "src_schemas": src_schemas,
        "tgt_schemas": tgt_schemas,
        "recommendation": rec,
    }))
}

async fn handle_list_tables(
    State(state): State<AppState>,
    Json(payload): Json<ConnectionRef>,
) -> Response {
    let cfg = match state.store.resolve_connection_ref(&payload) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let conn = match state.registry.get(cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let schema = payload
        .schema
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&cfg.schema)
        .to_string();
    let t0 = Instant::now();
    match conn.inspector().list_tables_fast(&cfg, &schema).await {
        Ok(tables) => json_ok(json!({
            "ok": true,
            "schema": schema,
            "tables": tables,
            "duration_ms": (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0,
        })),
        Err(e) => map_err_response(e),
    }
}

#[derive(Deserialize)]
struct ColumnMappingReq {
    #[serde(default)]
    source: ConnectionRef,
    #[serde(default)]
    target: ConnectionRef,
    #[serde(default)]
    source_schema: String,
    #[serde(default)]
    source_table: String,
    #[serde(default)]
    target_schema: String,
    #[serde(default)]
    target_table: String,
}

async fn handle_column_mapping(
    State(state): State<AppState>,
    Json(payload): Json<ColumnMappingReq>,
) -> Response {
    let src_tbl = payload.source_table.trim();
    if src_tbl.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "请先选择或输入源表名", None);
    }
    let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_sch = if payload.source_schema.trim().is_empty() {
        src_cfg.schema.clone()
    } else {
        payload.source_schema.trim().to_string()
    };
    let tgt_sch = if payload.target_schema.trim().is_empty() {
        tgt_cfg.schema.clone()
    } else {
        payload.target_schema.trim().to_string()
    };
    let tgt_tbl = if payload.target_table.trim().is_empty() {
        src_tbl.to_string()
    } else {
        payload.target_table.trim().to_string()
    };

    let src_conn = match state.registry.get(src_cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_ir = match src_conn
        .inspector()
        .inspect_table_schema(&src_cfg, &src_sch, src_tbl)
        .await
    {
        Ok(ir) => ir,
        Err(e) => return map_err_response(e),
    };

    let tgt_cols = if let Ok(tgt_conn) = state.registry.get(tgt_cfg.db_type) {
        if tgt_conn
            .inspector()
            .table_exists(&tgt_cfg, &tgt_sch, &tgt_tbl)
            .await
            .unwrap_or(false)
        {
            tgt_conn
                .inspector()
                .inspect_table_schema(&tgt_cfg, &tgt_sch, &tgt_tbl)
                .await
                .ok()
                .map(|ir| ir.columns)
        } else {
            None
        }
    } else {
        None
    };

    let mapping = build_visual_mapping(
        &src_ir,
        tgt_cfg.db_type,
        &tgt_sch,
        &tgt_tbl,
        tgt_cols.as_deref(),
    );
    json_ok(json!({ "ok": true, "mapping": mapping }))
}

async fn handle_schema_diff(
    State(state): State<AppState>,
    Json(payload): Json<ColumnMappingReq>,
) -> Response {
    let src_tbl = payload.source_table.trim();
    if src_tbl.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "请先选择源表名", None);
    }
    let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_sch = if payload.source_schema.trim().is_empty() {
        src_cfg.schema.clone()
    } else {
        payload.source_schema.trim().to_string()
    };
    let tgt_sch = if payload.target_schema.trim().is_empty() {
        tgt_cfg.schema.clone()
    } else {
        payload.target_schema.trim().to_string()
    };
    let tgt_tbl = if payload.target_table.trim().is_empty() {
        src_tbl.to_string()
    } else {
        payload.target_table.trim().to_string()
    };

    let src_conn = match state.registry.get(src_cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_conn = match state.registry.get(tgt_cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };

    let src_ir = match src_conn
        .inspector()
        .inspect_table_schema(&src_cfg, &src_sch, src_tbl)
        .await
    {
        Ok(r) => r,
        Err(e) => return map_err_response(e),
    };
    let tgt_ir = match tgt_conn
        .inspector()
        .inspect_table_schema(&tgt_cfg, &tgt_sch, &tgt_tbl)
        .await
    {
        Ok(r) => r,
        Err(e) => return map_err_response(e),
    };

    let report = compute_schema_diff(&src_ir, &tgt_ir, tgt_cfg.db_type);
    json_ok(json!({ "ok": true, "report": report }))
}

#[derive(Deserialize)]
struct ShardingPreviewReq {
    #[serde(default)]
    source: ConnectionRef,
    #[serde(default)]
    source_schema: String,
    #[serde(default)]
    source_table: String,
    #[serde(default)]
    shard_params: ShardParams,
}

async fn handle_sharding_preview(
    State(state): State<AppState>,
    Json(payload): Json<ShardingPreviewReq>,
) -> Response {
    let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_sch = if payload.source_schema.trim().is_empty() {
        src_cfg.schema.clone()
    } else {
        payload.source_schema.trim().to_string()
    };
    let src_tbl = if payload.source_table.trim().is_empty() {
        "example_table"
    } else {
        payload.source_table.trim()
    };

    match state
        .orchestrator
        .build_shard_where_list(&src_cfg, &src_sch, src_tbl, &payload.shard_params, false)
        .await
    {
        Ok(clauses) => json_ok(json!({
            "ok": true,
            "count": clauses.len(),
            "clauses": clauses,
        })),
        Err(e) => map_err_response(e),
    }
}

#[derive(Deserialize)]
struct StartJobReq {
    #[serde(default)]
    job_mode: String,
    #[serde(default)]
    retry_failed_only: bool,
    #[serde(default)]
    force_new: bool,
    #[serde(default)]
    source: ConnectionRef,
    #[serde(default)]
    target: ConnectionRef,
    #[serde(default)]
    source_schema: String,
    #[serde(default)]
    source_table: String,
    #[serde(default)]
    target_schema: String,
    #[serde(default)]
    target_table: String,
    #[serde(default)]
    local_dir: String,
    #[serde(default)]
    shard_params: ShardParams,
    #[serde(default)]
    tuning_params: TuningParams,
    /// Legacy v5 `[src, tgt]` pairs format
    #[serde(default)]
    column_pairs: Vec<[String; 2]>,
    /// Upgraded Rust mapping specs with optional banking masking transforms
    #[serde(default)]
    column_mappings: Vec<ColumnMappingInput>,
    #[serde(default)]
    ui_session: Option<Value>,
}

#[derive(Deserialize)]
struct ColumnMappingInput {
    source_col: String,
    target_col: String,
    #[serde(default)]
    transform: String,
}

async fn handle_start_job(
    State(state): State<AppState>,
    Json(payload): Json<StartJobReq>,
) -> Response {
    let mode = JobMode::parse_loose(&payload.job_mode);
    if let Some(sess) = payload.ui_session {
        let _ = state.store.save_ui_session(sess);
    }

    match mode {
        JobMode::DbSync => {
            let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
                Ok(c) => c,
                Err(e) => return map_err_response(e),
            };
            let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
                Ok(c) => c,
                Err(e) => return map_err_response(e),
            };
            if let Err(e) = enforce_write_guard(
                &tgt_cfg,
                "DB_SYNC",
                payload.tuning_params.explicit_prod_write_ack,
            ) {
                let _ = state.store.record_audit_log(
                    &tgt_cfg.id,
                    &tgt_cfg.name,
                    tgt_cfg.env_tag,
                    tgt_cfg.db_type,
                    "DB_SYNC",
                    &format!("{}.{}", payload.target_schema, payload.target_table),
                    "BLOCKED",
                    0,
                    json!({ "reason": "WriteGuard" }),
                    &e.to_string(),
                );
                return map_err_response(e);
            }

            let src_tbl = payload.source_table.trim().to_string();
            let tgt_tbl = payload.target_table.trim().to_string();
            if src_tbl.is_empty() || tgt_tbl.is_empty() {
                return json_error(StatusCode::BAD_REQUEST, "请指定源表名与目标表名", None);
            }

            if let Err(e) = state.orchestrator.try_acquire_run_lock() {
                return map_err_response(e);
            }

            let src_sch = if payload.source_schema.trim().is_empty() {
                src_cfg.schema.clone()
            } else {
                payload.source_schema.trim().to_string()
            };
            let tgt_sch = if payload.target_schema.trim().is_empty() {
                tgt_cfg.schema.clone()
            } else {
                payload.target_schema.trim().to_string()
            };

            let mappings: Vec<ColumnMappingSpec> = if !payload.column_mappings.is_empty() {
                payload
                    .column_mappings
                    .into_iter()
                    .filter(|m| !m.source_col.trim().is_empty() && !m.target_col.trim().is_empty())
                    .map(|m| ColumnMappingSpec {
                        source_col: m.source_col.trim().to_string(),
                        target_col: m.target_col.trim().to_string(),
                        transform: ColumnTransform::parse_loose(&m.transform),
                    })
                    .collect()
            } else {
                payload
                    .column_pairs
                    .into_iter()
                    .filter(|p| !p[0].trim().is_empty() && !p[1].trim().is_empty())
                    .map(|p| ColumnMappingSpec {
                        source_col: p[0].trim().to_string(),
                        target_col: p[1].trim().to_string(),
                        transform: ColumnTransform::None,
                    })
                    .collect()
            };

            let orch = Arc::clone(&state.orchestrator);
            tokio::spawn(async move {
                let _ = orch
                    .run_db_to_db_sync(
                        src_cfg,
                        tgt_cfg,
                        src_sch,
                        src_tbl,
                        tgt_sch,
                        tgt_tbl,
                        payload.shard_params,
                        payload.tuning_params,
                        (!mappings.is_empty()).then_some(mappings),
                        payload.retry_failed_only,
                        payload.force_new,
                    )
                    .await;
            });
            json_ok(json!({ "ok": true }))
        }
        JobMode::LocalBackup => {
            let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
                Ok(c) => c,
                Err(e) => return map_err_response(e),
            };
            let src_tbl = payload.source_table.trim().to_string();
            if src_tbl.is_empty() {
                return json_error(StatusCode::BAD_REQUEST, "请指定待备份的源表名", None);
            }
            let out_dir = match validate_local_dir(&payload.local_dir) {
                Ok(p) => p.to_string_lossy().to_string(),
                Err(e) => return map_err_response(e),
            };
            if let Err(e) = state.orchestrator.try_acquire_run_lock() {
                return map_err_response(e);
            }
            let src_sch = if payload.source_schema.trim().is_empty() {
                src_cfg.schema.clone()
            } else {
                payload.source_schema.trim().to_string()
            };
            let orch = Arc::clone(&state.orchestrator);
            tokio::spawn(async move {
                let _ = orch
                    .run_backup_to_local(
                        src_cfg,
                        src_sch,
                        src_tbl,
                        out_dir,
                        payload.shard_params,
                        payload.tuning_params,
                        payload.retry_failed_only,
                        payload.force_new,
                    )
                    .await;
            });
            json_ok(json!({ "ok": true }))
        }
        JobMode::LocalRestore => {
            let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
                Ok(c) => c,
                Err(e) => return map_err_response(e),
            };
            if let Err(e) = enforce_write_guard(
                &tgt_cfg,
                "LOCAL_RESTORE",
                payload.tuning_params.explicit_prod_write_ack,
            ) {
                return map_err_response(e);
            }
            let tgt_tbl = payload.target_table.trim().to_string();
            if tgt_tbl.is_empty() {
                return json_error(StatusCode::BAD_REQUEST, "请指定还原的目标表名", None);
            }
            let in_dir = match validate_local_dir(&payload.local_dir) {
                Ok(p) => p.to_string_lossy().to_string(),
                Err(e) => return map_err_response(e),
            };
            if let Err(e) = state.orchestrator.try_acquire_run_lock() {
                return map_err_response(e);
            }
            let tgt_sch = if payload.target_schema.trim().is_empty() {
                tgt_cfg.schema.clone()
            } else {
                payload.target_schema.trim().to_string()
            };
            let orch = Arc::clone(&state.orchestrator);
            tokio::spawn(async move {
                let _ = orch
                    .run_restore_from_local(
                        tgt_cfg,
                        tgt_sch,
                        tgt_tbl,
                        in_dir,
                        payload.tuning_params,
                        payload.retry_failed_only,
                        payload.force_new,
                    )
                    .await;
            });
            json_ok(json!({ "ok": true }))
        }
    }
}

#[derive(Deserialize)]
struct StopReq {
    #[serde(default)]
    mode: String,
}

async fn handle_stop_job(State(state): State<AppState>, Json(payload): Json<StopReq>) -> Response {
    if payload.mode.trim().eq_ignore_ascii_case("FORCE") {
        state.orchestrator.request_force_abort();
    } else {
        state.orchestrator.request_safe_stop();
    }
    json_ok(json!({ "ok": true }))
}

async fn handle_clear_logs(State(state): State<AppState>) -> Response {
    state.orchestrator.clear_logs();
    json_ok(json!({ "ok": true }))
}

async fn handle_gc(State(state): State<AppState>) -> Response {
    state
        .orchestrator
        .log("[Rust 内存诊断] Rust 零 GC 架构已自动确定性释放所有分片缓冲区，无需手动 GC。");
    json_ok(json!({ "ok": true, "collected": 0 }))
}

#[derive(Deserialize)]
struct RestoreIdxReq {
    #[serde(default)]
    target: ConnectionRef,
    #[serde(default)]
    target_schema: String,
    #[serde(default)]
    target_table: String,
    #[serde(default)]
    explicit_prod_write_ack: bool,
}

async fn handle_restore_indexes(
    State(state): State<AppState>,
    Json(payload): Json<RestoreIdxReq>,
) -> Response {
    let tgt_tbl = payload.target_table.trim().to_string();
    if tgt_tbl.is_empty() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "请先指定要恢复索引的目标表名",
            None,
        );
    }
    let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    if let Err(e) = enforce_write_guard(&tgt_cfg, "INDEX_RESTORE", payload.explicit_prod_write_ack)
    {
        return map_err_response(e);
    }
    let tgt_sch = if payload.target_schema.trim().is_empty() {
        tgt_cfg.schema.clone()
    } else {
        payload.target_schema.trim().to_string()
    };
    let backup =
        match state
            .store
            .load_index_backup(&tgt_cfg.endpoint_fingerprint(), &tgt_sch, &tgt_tbl)
        {
            Ok(Some(b)) => b,
            Ok(None) => {
                return json_error(
                    StatusCode::NOT_FOUND,
                    &format!("未找到表 {tgt_sch}.{tgt_tbl} 的索引备份记录"),
                    None,
                );
            }
            Err(e) => return map_err_response(e),
        };

    let conn = match state.registry.get(tgt_cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let orch = Arc::clone(&state.orchestrator);
    let store = Arc::clone(&state.store);
    let resp_msg = format!("已在后台启动索引恢复与 ANALYZE ({tgt_sch}.{tgt_tbl})");
    tokio::spawn(async move {
        let log_cb = orch.make_log_callback();
        let t0 = Instant::now();
        if let Some(hooks) = conn.lifecycle_hooks() {
            match hooks
                .rebuild_indexes_and_constraints(&tgt_cfg, &backup, true, &log_cb)
                .await
            {
                Ok(_) => {
                    let _ = store.record_audit_log(
                        &tgt_cfg.id,
                        &tgt_cfg.name,
                        tgt_cfg.env_tag,
                        tgt_cfg.db_type,
                        "INDEX_RESTORE",
                        &format!("{tgt_sch}.{tgt_tbl}"),
                        "SUCCESS",
                        t0.elapsed().as_millis() as u64,
                        json!({}),
                        "",
                    );
                }
                Err(e) => orch.log(&format!("[手动恢复索引失败] {e}")),
            }
        }
    });

    json_ok(json!({
        "ok": true,
        "message": resp_msg,
    }))
}

#[derive(Deserialize)]
struct ReconcileReq {
    #[serde(default)]
    source: ConnectionRef,
    #[serde(default)]
    target: ConnectionRef,
    #[serde(default)]
    source_schema: String,
    #[serde(default)]
    source_table: String,
    #[serde(default)]
    target_schema: String,
    #[serde(default)]
    target_table: String,
    #[serde(default)]
    where_filter: String,
    #[serde(default)]
    sum_columns: Vec<String>,
}

async fn handle_reconcile(
    State(state): State<AppState>,
    Json(payload): Json<ReconcileReq>,
) -> Response {
    let src_cfg = match state.store.resolve_connection_ref(&payload.source) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let tgt_cfg = match state.store.resolve_connection_ref(&payload.target) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let src_sch = if payload.source_schema.trim().is_empty() {
        src_cfg.schema.clone()
    } else {
        payload.source_schema.trim().to_string()
    };
    let tgt_sch = if payload.target_schema.trim().is_empty() {
        tgt_cfg.schema.clone()
    } else {
        payload.target_schema.trim().to_string()
    };
    let src_tbl = payload.source_table.trim();
    let tgt_tbl = if payload.target_table.trim().is_empty() {
        src_tbl
    } else {
        payload.target_table.trim()
    };

    match state
        .orchestrator
        .run_reconciliation(
            &src_cfg,
            &tgt_cfg,
            &src_sch,
            src_tbl,
            &tgt_sch,
            tgt_tbl,
            &payload.where_filter,
            &payload.sum_columns,
        )
        .await
    {
        Ok(report) => json_ok(json!({ "ok": true, "report": report })),
        Err(e) => map_err_response(e),
    }
}

#[derive(Deserialize)]
struct RadarQueryReq {
    #[serde(default)]
    connection: ConnectionRef,
    #[serde(default)]
    include_all: bool,
}

async fn handle_radar_query(
    State(state): State<AppState>,
    Json(payload): Json<RadarQueryReq>,
) -> Response {
    let cfg = match state.store.resolve_connection_ref(&payload.connection) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let conn = match state.registry.get(cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let rows = match conn.session_radar() {
        Some(radar) => radar
            .query_active_sessions(&cfg, payload.include_all)
            .await
            .unwrap_or_default(),
        None => Vec::new(),
    };
    let wal_lag = match conn.lag_probe() {
        Some(p) => p.check_lag_bytes(&cfg).await.unwrap_or(0),
        None => 0,
    };

    json_ok(json!({
        "ok": true,
        "rows": rows,
        "wal_lag_bytes": wal_lag,
        "endpoint_label": cfg.display_label(),
    }))
}

#[derive(Deserialize)]
struct RadarCancelReq {
    #[serde(default)]
    connection: ConnectionRef,
    pid: i64,
    #[serde(default)]
    terminate: bool,
}

async fn handle_radar_cancel(
    State(state): State<AppState>,
    Json(payload): Json<RadarCancelReq>,
) -> Response {
    if payload.pid <= 0 {
        return json_error(StatusCode::BAD_REQUEST, "无效的服务端 PID", None);
    }
    let cfg = match state.store.resolve_connection_ref(&payload.connection) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let conn = match state.registry.get(cfg.db_type) {
        Ok(c) => c,
        Err(e) => return map_err_response(e),
    };
    let Some(radar) = conn.session_radar() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "该数据库方言暂不支持远程会话取消",
            None,
        );
    };

    match radar
        .cancel_backend_pid(&cfg, payload.pid, payload.terminate)
        .await
    {
        Ok(ok) => {
            let act = if payload.terminate {
                "RADAR_KILL"
            } else {
                "RADAR_CANCEL"
            };
            let _ = state.store.record_audit_log(
                &cfg.id,
                &cfg.name,
                cfg.env_tag,
                cfg.db_type,
                act,
                &format!("PID={}", payload.pid),
                if ok { "SUCCESS" } else { "NOOP" },
                0,
                json!({}),
                "",
            );
            state.orchestrator.log(&format!(
                "[服务端会话干预] 对 PID={} 执行 {}: {}",
                payload.pid,
                act,
                if ok { "成功" } else { "已结束" }
            ));
            json_ok(json!({ "ok": true, "cancelled": ok }))
        }
        Err(e) => map_err_response(e),
    }
}

async fn handle_save_session(
    State(state): State<AppState>,
    Json(payload): Json<Value>,
) -> Response {
    match state.store.save_ui_session(payload) {
        Ok(_) => json_ok(json!({ "ok": true })),
        Err(e) => map_err_response(e),
    }
}

#[derive(Deserialize)]
struct SystemPathReq {
    #[serde(default)]
    initial_dir: String,
    #[serde(default)]
    path: String,
}

async fn handle_pick_directory(
    State(state): State<AppState>,
    Json(payload): Json<SystemPathReq>,
) -> Response {
    let Some(bridge) = state.desktop_bridge.as_ref() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "当前为无头/浏览器模式，请直接输入目录路径或使用桌面版应用",
            None,
        );
    };
    let initial = if payload.initial_dir.trim().is_empty() {
        None
    } else {
        Some(PathBuf::from(payload.initial_dir.trim()))
    };
    match bridge.pick_directory(initial).await {
        Ok(selected) => json_ok(json!({
            "ok": true,
            "path": selected.map(|p| p.to_string_lossy().to_string()),
        })),
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &e, None),
    }
}

async fn handle_pick_sqlite_file(
    State(state): State<AppState>,
    Json(payload): Json<SystemPathReq>,
) -> Response {
    let Some(bridge) = state.desktop_bridge.as_ref() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "当前为无头/浏览器模式，请直接输入 SQLite 文件路径或使用桌面版应用",
            None,
        );
    };
    let initial = if payload.initial_dir.trim().is_empty() {
        None
    } else {
        Some(PathBuf::from(payload.initial_dir.trim()))
    };
    match bridge.pick_sqlite_file(initial).await {
        Ok(selected) => json_ok(json!({
            "ok": true,
            "path": selected.map(|p| p.to_string_lossy().to_string()),
        })),
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &e, None),
    }
}

async fn handle_open_path(
    State(state): State<AppState>,
    Json(payload): Json<SystemPathReq>,
) -> Response {
    let Some(bridge) = state.desktop_bridge.as_ref() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "当前为无头/浏览器模式，仅桌面版支持一键打开本地文件管理器",
            None,
        );
    };
    let validated = match validate_local_dir(&payload.path) {
        Ok(p) => p,
        Err(e) => return map_err_response(e),
    };
    if let Err(e) = std::fs::create_dir_all(&validated) {
        return json_error(
            StatusCode::BAD_REQUEST,
            &format!("无法创建或访问目录: {e}"),
            None,
        );
    }
    match bridge.open_in_file_manager(validated).await {
        Ok(()) => json_ok(json!({ "ok": true })),
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &e, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Method;
    use connector_sqlite::SqliteConnector;
    use http_body_util::BodyExt;
    use tempfile::TempDir;
    use tower::ServiceExt;

    fn test_app() -> (Router, TempDir) {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(StateStore::open(dir.path().join("state.db")).unwrap());
        let mut reg = ConnectorRegistry::new();
        reg.register(Arc::new(SqliteConnector::new()));
        let state = AppState::new(store, Arc::new(reg));
        (build_router(state), dir)
    }

    async fn read_json(resp: Response) -> Value {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn test_security_csrf_enforcement_and_csp_headers() {
        let (app, _dir) = test_app();

        // 1. POST without session/CSRF must be rejected with 403
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/jobs/clear_logs")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert!(resp.headers().contains_key("Content-Security-Policy"));
        assert_eq!(resp.headers().get("X-Frame-Options").unwrap(), "DENY");

        // 2. GET /api/bootstrap issues HttpOnly cookie + csrf_token
        let boot = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/api/bootstrap")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(boot.status(), StatusCode::OK);
        let cookie_hdr = boot
            .headers()
            .get(SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(cookie_hdr.contains("HttpOnly"));
        assert!(cookie_hdr.contains("SameSite=Strict"));
        let sid_pair = cookie_hdr.split(';').next().unwrap().to_string();
        let body = read_json(boot).await;
        let csrf = body["csrf_token"].as_str().unwrap().to_string();

        // 3. POST with valid Cookie + X-CSRF-Token succeeds
        let ok_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/jobs/clear_logs")
                    .header(CONTENT_TYPE, "application/json")
                    .header(COOKIE, &sid_pair)
                    .header("X-CSRF-Token", &csrf)
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_prod_readonly_lock_blocks_job_start_and_records_audit() {
        let (app, dir) = test_app();

        // Bootstrap to get session + CSRF
        let boot = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/bootstrap")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let sid_pair = boot
            .headers()
            .get(SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let csrf = read_json(boot).await["csrf_token"]
            .as_str()
            .unwrap()
            .to_string();

        let db_path = dir.path().join("prod.sqlite").to_string_lossy().to_string();
        // Save PROD connection with readonly_lock=true
        let save_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/connections/save")
                    .header(CONTENT_TYPE, "application/json")
                    .header(COOKIE, &sid_pair)
                    .header("X-CSRF-Token", &csrf)
                    .body(Body::from(
                        json!({
                            "name": "CoreProd",
                            "db_type": "SQLITE",
                            "env_tag": "PROD",
                            "readonly_lock": true,
                            "host": "local",
                            "port": 0,
                            "dbname": db_path,
                            "user": ""
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(save_resp.status(), StatusCode::OK);
        let conn_id = read_json(save_resp).await["connection"]["id"]
            .as_str()
            .unwrap()
            .to_string();

        // Attempt DB_SYNC writing to PROD readonly connection -> MUST be HTTP 403!
        let blocked = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/jobs/start")
                    .header(CONTENT_TYPE, "application/json")
                    .header(COOKIE, &sid_pair)
                    .header("X-CSRF-Token", &csrf)
                    .body(Body::from(
                        json!({
                            "job_mode": "DB_SYNC",
                            "source": { "conn_id": conn_id },
                            "target": { "conn_id": conn_id },
                            "source_table": "a",
                            "target_table": "b"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(blocked.status(), StatusCode::FORBIDDEN);

        // Verify blocked attempt was recorded in audit_logs
        let audits = app
            .oneshot(
                Request::builder()
                    .uri("/api/audit_logs")
                    .header(COOKIE, &sid_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let audit_json = read_json(audits).await;
        assert_eq!(audit_json["audit_logs"][0]["status"], "BLOCKED");
    }

    #[tokio::test]
    async fn test_embedded_static_assets_and_path_traversal_rejection() {
        let (app, _dir) = test_app();
        let index = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(index.status(), StatusCode::OK);

        let evil = app
            .oneshot(
                Request::builder()
                    .uri("/..%2fCargo.toml")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(evil.status(), StatusCode::NOT_FOUND);
    }

    struct MockDesktopBridge {
        base_dir: PathBuf,
    }

    #[async_trait::async_trait]
    impl DesktopBridge for MockDesktopBridge {
        async fn pick_directory(
            &self,
            _initial_dir: Option<PathBuf>,
        ) -> Result<Option<PathBuf>, String> {
            Ok(Some(self.base_dir.join("picked_archive")))
        }

        async fn pick_sqlite_file(
            &self,
            _initial_dir: Option<PathBuf>,
        ) -> Result<Option<PathBuf>, String> {
            Ok(Some(self.base_dir.join("sample.sqlite")))
        }

        async fn open_in_file_manager(&self, path: PathBuf) -> Result<(), String> {
            if path.exists() {
                Ok(())
            } else {
                Err("path does not exist".into())
            }
        }

        fn default_backup_dir(&self) -> Option<PathBuf> {
            Some(self.base_dir.join("desktop_backups"))
        }
    }

    #[tokio::test]
    async fn test_desktop_bridge_endpoints_and_csrf_protection() {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(StateStore::open(dir.path().join("state.db")).unwrap());
        let mut reg = ConnectorRegistry::new();
        reg.register(Arc::new(SqliteConnector::new()));
        let state =
            AppState::new(store, Arc::new(reg)).with_desktop_bridge(Arc::new(MockDesktopBridge {
                base_dir: dir.path().to_path_buf(),
            }));
        let app = build_router(state);

        // 1. POST /api/system/pick_directory without CSRF must be 403
        let blocked = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/system/pick_directory")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(blocked.status(), StatusCode::FORBIDDEN);

        // 2. Bootstrap reports desktop_mode = true and custom default_backup_dir
        let boot = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/bootstrap")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let sid_pair = boot
            .headers()
            .get(SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let boot_json = read_json(boot).await;
        assert_eq!(boot_json["desktop_mode"], true);
        assert!(boot_json["default_backup_dir"]
            .as_str()
            .unwrap()
            .ends_with("desktop_backups"));
        let csrf = boot_json["csrf_token"].as_str().unwrap().to_string();

        // 3. Authenticated pick_directory & pick_sqlite_file & open_path succeed
        let pick_dir = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/system/pick_directory")
                    .header(CONTENT_TYPE, "application/json")
                    .header(COOKIE, &sid_pair)
                    .header("X-CSRF-Token", &csrf)
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pick_dir.status(), StatusCode::OK);
        let dir_json = read_json(pick_dir).await;
        assert!(dir_json["path"]
            .as_str()
            .unwrap()
            .ends_with("picked_archive"));

        let pick_sql = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/system/pick_sqlite_file")
                    .header(CONTENT_TYPE, "application/json")
                    .header(COOKIE, &sid_pair)
                    .header("X-CSRF-Token", &csrf)
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pick_sql.status(), StatusCode::OK);
        assert!(read_json(pick_sql).await["path"]
            .as_str()
            .unwrap()
            .ends_with("sample.sqlite"));

        let open_dir = dir.path().join("open_target");
        let open_resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/system/open_path")
                    .header(CONTENT_TYPE, "application/json")
                    .header(COOKIE, &sid_pair)
                    .header("X-CSRF-Token", &csrf)
                    .body(Body::from(
                        json!({ "path": open_dir.to_string_lossy() }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(open_resp.status(), StatusCode::OK);
        assert!(open_dir.exists());
    }
}
