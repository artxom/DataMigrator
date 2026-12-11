//! Hetero DB Migrator — Tauri v2 Native Desktop Application.
//!
//! Architecture:
//! - Data Plane: 100% native multi-threaded Rust engine (Tokio + native TCP/COPY/SQL drivers +
//!   direct OS disk/memory I/O). Zero migration payload bytes ever enter the WebView.
//! - Control Plane: Embedded `127.0.0.1:<ephemeral_port>` Axum BFF inside the same process,
//!   displayed inside a native OS WebView window (WKWebView / WebView2 / WebKitGTK) with
//!   native OS folder/file dialogs via `tauri-plugin-dialog`.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use connector_mysql::MysqlConnector;
use connector_postgres::PostgresConnector;
use connector_sqlite::SqliteConnector;
use migrator_server::{bind_local_server, AppState, DesktopBridge};
use migrator_spi::ConnectorRegistry;
use migrator_store::StateStore;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tauri::{AppHandle, Manager, RunEvent, WebviewUrl, WebviewWindowBuilder};
use tauri_plugin_dialog::DialogExt;
use tokio::sync::oneshot;

struct TauriDesktopBridge {
    app_handle: AppHandle,
    backup_dir: PathBuf,
}

#[async_trait::async_trait]
impl DesktopBridge for TauriDesktopBridge {
    async fn pick_directory(
        &self,
        initial_dir: Option<PathBuf>,
    ) -> Result<Option<PathBuf>, String> {
        let mut builder = self
            .app_handle
            .dialog()
            .file()
            .set_title("选择本地分片归档目录");
        if let Some(dir) = initial_dir.filter(|p| p.exists()) {
            let start_dir = if dir.is_file() {
                dir.parent().map(|p| p.to_path_buf()).unwrap_or(dir)
            } else {
                dir
            };
            builder = builder.set_directory(start_dir);
        }

        let (tx, rx) = oneshot::channel();
        builder.pick_folder(move |picked| {
            let result = picked.and_then(|fp| fp.into_path().ok());
            let _ = tx.send(result);
        });

        rx.await.map_err(|_| "目录选择对话框被意外中断".to_string())
    }

    async fn pick_sqlite_file(
        &self,
        initial_dir: Option<PathBuf>,
    ) -> Result<Option<PathBuf>, String> {
        let mut builder = self
            .app_handle
            .dialog()
            .file()
            .set_title("选择 SQLite 数据库文件")
            .add_filter("SQLite 数据库", &["db", "sqlite", "sqlite3"]);
        if let Some(path) = initial_dir.filter(|p| p.exists()) {
            let start_dir = if path.is_file() {
                path.parent().map(|p| p.to_path_buf()).unwrap_or(path)
            } else {
                path
            };
            builder = builder.set_directory(start_dir);
        }

        let (tx, rx) = oneshot::channel();
        builder.pick_file(move |picked| {
            let result = picked.and_then(|fp| fp.into_path().ok());
            let _ = tx.send(result);
        });

        rx.await.map_err(|_| "文件选择对话框被意外中断".to_string())
    }

    async fn open_in_file_manager(&self, path: PathBuf) -> Result<(), String> {
        open::that_detached(&path).map_err(|e| format!("无法打开本地文件管理器: {e}"))
    }

    fn default_backup_dir(&self) -> Option<PathBuf> {
        Some(self.backup_dir.clone())
    }
}

fn build_registry() -> Arc<ConnectorRegistry> {
    let mut reg = ConnectorRegistry::new();
    reg.register(Arc::new(PostgresConnector::postgres()));
    reg.register(Arc::new(PostgresConnector::dws()));
    reg.register(Arc::new(PostgresConnector::kingbase()));
    reg.register(Arc::new(MysqlConnector::mysql()));
    reg.register(Arc::new(MysqlConnector::mariadb()));
    reg.register(Arc::new(MysqlConnector::tidb()));
    reg.register(Arc::new(MysqlConnector::oceanbase_mysql()));
    reg.register(Arc::new(SqliteConnector::new()));
    Arc::new(reg)
}

fn ensure_private_dir(dir: &PathBuf) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

struct DesktopRuntimeGuard {
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
    state: AppState,
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let app = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
            // 1. Resolve writable OS application data directory (safe inside /Applications & Program Files)
            let data_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| std::env::temp_dir().join("hetero-db-migrator"));
            ensure_private_dir(&data_dir)?;

            // User-friendly default backup folder in Documents when available
            let backup_dir = app
                .path()
                .document_dir()
                .map(|d| d.join("HeteroDBMigrator-Backups"))
                .unwrap_or_else(|_| data_dir.join("backups"));

            let state_db_path = data_dir.join("migration_state.db");
            let store = Arc::new(StateStore::open(&state_db_path)?);
            let registry = build_registry();

            let bridge = Arc::new(TauriDesktopBridge {
                app_handle: app.handle().clone(),
                backup_dir,
            });
            let state = AppState::new(store, registry).with_desktop_bridge(bridge);
            state.orchestrator.log(
                "Tauri v2 原生桌面工作台已启动（原生多核 Rust 数据引擎 + 本地受保护控制面）。",
            );

            // 2. Bind local 127.0.0.1 ephemeral BFF server inside the same process
            let (listener, local_addr, router) =
                tauri::async_runtime::block_on(bind_local_server(0, state.clone()))?;
            let url_str = format!("http://127.0.0.1:{}", local_addr.port());
            tracing::info!("Hetero DB Migrator Desktop BFF listening on {}", url_str);

            let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
            tauri::async_runtime::spawn(async move {
                let server = axum::serve(listener, router).with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                });
                if let Err(e) = server.await {
                    tracing::error!("Embedded BFF server error: {e}");
                }
            });

            app.manage(DesktopRuntimeGuard {
                shutdown_tx: Mutex::new(Some(shutdown_tx)),
                state,
            });

            // 3. Register standard macOS application menu so Cmd+C / Cmd+V / Cmd+A work in WKWebView
            #[cfg(target_os = "macos")]
            {
                let menu = tauri::menu::Menu::default(app.handle())?;
                app.set_menu(menu)?;
            }

            // 4. Open native OS WebView window pointing strictly to our same-origin 127.0.0.1 BFF
            let parsed_url = url_str
                .parse::<tauri::Url>()
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;
            WebviewWindowBuilder::new(app, "main", WebviewUrl::External(parsed_url))
                .title("Hetero DB Migrator — 异构数据库高速迁移与归档工作台")
                .inner_size(1440.0, 900.0)
                .min_inner_size(1024.0, 680.0)
                .center()
                .resizable(true)
                .build()?;

            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("Failed to build Hetero DB Migrator Tauri v2 desktop application");

    app.run(|app_handle, event| {
        if let RunEvent::Exit = event {
            if let Some(guard) = app_handle.try_state::<DesktopRuntimeGuard>() {
                guard.state.orchestrator.request_force_abort();
                if let Ok(mut tx_lock) = guard.shutdown_tx.lock() {
                    if let Some(tx) = tx_lock.take() {
                        let _ = tx.send(());
                    }
                }
            }
        }
    });
}
