//! Hetero DB Migrator — Pure Rust Native GUI Desktop Workbench.
//!
//! Zero WebView2, Zero Chromium, Zero Electron, Zero local HTTP port, Zero internet required:
//! - Single standalone executable (~12–16 MB) ready for air-gapped enterprise intranet PCs.
//! - Direct in-process `Arc<...>` binding to the multi-core Rust `MigrationOrchestrator`.
//! - `eframe` / `egui` + `wgpu` backend (DirectX 12 with Microsoft WARP software fallback on
//!   Windows VDI/RDP, Metal on macOS, Vulkan/GLES on Linux).

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod fonts;
mod state;
mod theme;
mod ui_panels;
mod ui_workbench;

use connector_mysql::MysqlConnector;
use connector_postgres::PostgresConnector;
use connector_sqlite::SqliteConnector;
use eframe::egui;
use migrator_spi::ConnectorRegistry;
use migrator_store::StateStore;
use state::{DesktopApp, WorkspaceTab};
use std::path::{Path, PathBuf};
use std::sync::Arc;

impl eframe::App for DesktopApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_runtime_and_events(ctx);
        let p = self.palette();

        ui_workbench::render_topbar(self, ctx, &p);
        ui_workbench::render_left_sidebar(self, ctx, &p);

        egui::CentralPanel::default()
            .frame(
                egui::Frame::new()
                    .fill(p.subtle)
                    .inner_margin(egui::Margin::same(10)),
            )
            .show(ctx, |ui| {
                // Workspace tab bar
                ui.horizontal(|ui| {
                    ui.selectable_value(
                        &mut self.active_tab,
                        WorkspaceTab::Workbench,
                        "任务配置与字段映射",
                    );
                    let mon_label = if self.telemetry.is_running {
                        format!("运行监控 ({} 活跃)", self.telemetry.active_shards.len())
                    } else {
                        "运行监控".to_string()
                    };
                    ui.selectable_value(&mut self.active_tab, WorkspaceTab::Monitor, mon_label);
                    ui.selectable_value(
                        &mut self.active_tab,
                        WorkspaceTab::ReconDiff,
                        "数据轧差与结构比对",
                    );
                    ui.selectable_value(&mut self.active_tab, WorkspaceTab::Radar, "服务端会话");
                    ui.selectable_value(&mut self.active_tab, WorkspaceTab::Audit, "操作审计");
                });
                ui.separator();
                ui.add_space(4.0);

                egui::ScrollArea::vertical()
                    .id_salt("main_workspace_scroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| match self.active_tab {
                        WorkspaceTab::Workbench => {
                            ui_workbench::render_tab_workbench(self, ui, ctx, &p);
                        }
                        WorkspaceTab::Monitor => {
                            ui_panels::render_tab_monitor(self, ui, &p);
                        }
                        WorkspaceTab::ReconDiff => {
                            ui_panels::render_tab_recon_diff(self, ui, ctx, &p);
                        }
                        WorkspaceTab::Radar => {
                            ui_panels::render_tab_radar(self, ui, ctx, &p);
                        }
                        WorkspaceTab::Audit => {
                            ui_panels::render_tab_audit(self, ui, ctx, &p);
                        }
                    });
            });

        ui_panels::render_modals_and_toasts(self, ctx, &p);
    }

    fn on_exit(&mut self) {
        self.orchestrator.request_force_abort();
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

/// Resolve a writable directory for `migration_state.db` and AEAD key files.
/// Prefers portable directory beside the executable if writable (ideal for green intranet USB/folder use),
/// falling back cleanly to the OS user data directory when launched from read-only install dirs.
fn resolve_writable_data_dir() -> PathBuf {
    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            let inside_app_bundle = exe_dir.to_string_lossy().contains(".app/Contents/MacOS");
            if !inside_app_bundle && is_dir_writable(exe_dir) {
                return exe_dir.to_path_buf();
            }
        }
    }

    let fallback =
        os_user_data_dir().unwrap_or_else(|| std::env::temp_dir().join("hetero-db-migrator"));
    let _ = std::fs::create_dir_all(&fallback);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&fallback, std::fs::Permissions::from_mode(0o700));
    }
    fallback
}

fn is_dir_writable(dir: &Path) -> bool {
    let probe = dir.join(".migrator_write_probe.tmp");
    if std::fs::write(&probe, b"ok").is_ok() {
        let _ = std::fs::remove_file(&probe);
        true
    } else {
        false
    }
}

fn os_user_data_dir() -> Option<PathBuf> {
    #[cfg(target_os = "windows")]
    {
        std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .map(|p| p.join("HeteroDBMigrator"))
    }
    #[cfg(target_os = "macos")]
    {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|p| p.join("Library/Application Support/HeteroDBMigrator"))
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .map(|p| p.join(".local/share"))
            })
            .map(|p| p.join("hetero-db-migrator"))
    }
}

fn main() -> eframe::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to initialize multi-threaded Tokio runtime"),
    );

    let data_dir = resolve_writable_data_dir();
    let state_db = data_dir.join("migration_state.db");
    let store = Arc::new(StateStore::open(&state_db).expect("Failed to open SQLite state store"));
    let registry = build_registry();
    let default_backup_dir = data_dir.join("backups");

    let mut viewport = egui::ViewportBuilder::default()
        .with_title("Hetero DB Migrator — 异构数据库高速迁移与归档工作台 (Pure Rust)")
        .with_inner_size([1440.0, 900.0])
        .with_min_inner_size([1024.0, 680.0]);

    if let Ok(icon) = eframe::icon_data::from_png_bytes(include_bytes!("../icons/128x128.png")) {
        viewport = viewport.with_icon(Arc::new(icon));
    }

    let native_options = eframe::NativeOptions {
        viewport,
        renderer: eframe::Renderer::Wgpu,
        ..Default::default()
    };

    eframe::run_native(
        "Hetero DB Migrator",
        native_options,
        Box::new(move |cc| {
            let font_path = fonts::configure_cjk_fonts(&cc.egui_ctx);
            let app = DesktopApp::new(rt, store, registry, default_backup_dir, font_path);
            app.palette().apply(&cc.egui_ctx);
            Ok(Box::new(app))
        }),
    )
}
