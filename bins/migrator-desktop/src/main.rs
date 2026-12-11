//! Hetero DB Migrator — Pure Rust CPU-Rendered Native Desktop Workbench.
//!
//! Designed specifically for air-gapped enterprise intranet PCs & Virtual Machines:
//! - ZERO WebView2 / Chromium / Electron
//! - ZERO DirectX 12 / Vulkan / OpenGL GPU driver dependency (pure CPU `softbuffer` GDI BitBlt)
//! - ZERO local HTTP port listener (zero Windows Firewall prompts)
//! - Direct in-process `Arc<...>` binding to the multi-core Rust `MigrationOrchestrator`
//! - Guaranteed visible crash diagnostics (`migrator_crash.log` + native Win32 `MessageBoxW`)

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod fonts;
mod state;
mod theme;
mod ui_panels;
mod ui_workbench;

use connector_mysql::MysqlConnector;
use connector_postgres::PostgresConnector;
use connector_sqlite::SqliteConnector;
use egui_software_backend::{
    run_app_with_software_backend, App as SoftwareApp, SoftwareBackend,
    SoftwareBackendAppConfiguration,
};
use migrator_spi::ConnectorRegistry;
use migrator_store::StateStore;
use state::{DesktopApp, WorkspaceTab};
use std::path::{Path, PathBuf};
use std::sync::Arc;

impl SoftwareApp for DesktopApp {
    fn ui(&mut self, ui: &mut egui::Ui, _software_backend: &mut SoftwareBackend) {
        let ctx = ui.ctx().clone();
        self.poll_runtime_and_events(&ctx);
        let p = self.palette();

        ui_workbench::render_topbar(self, ui, &ctx, &p);
        ui_workbench::render_left_sidebar(self, ui, &ctx, &p);

        egui::CentralPanel::default()
            .frame(
                egui::Frame::new()
                    .fill(p.subtle)
                    .inner_margin(egui::Margin::same(10)),
            )
            .show_inside(ui, |ui| {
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
                            ui_workbench::render_tab_workbench(self, ui, &ctx, &p);
                        }
                        WorkspaceTab::Monitor => {
                            ui_panels::render_tab_monitor(self, ui, &p);
                        }
                        WorkspaceTab::ReconDiff => {
                            ui_panels::render_tab_recon_diff(self, ui, &ctx, &p);
                        }
                        WorkspaceTab::Radar => {
                            ui_panels::render_tab_radar(self, ui, &ctx, &p);
                        }
                        WorkspaceTab::Audit => {
                            ui_panels::render_tab_audit(self, ui, &ctx, &p);
                        }
                    });
            });

        ui_panels::render_modals_and_toasts(self, &ctx, &p);
    }

    fn on_exit(&mut self, _ctx: &egui::Context) {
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

fn load_window_icon() -> Option<egui::IconData> {
    let img = image::load_from_memory(include_bytes!("../icons/128x128.png")).ok()?;
    let rgba = img.to_rgba8();
    let (width, height) = rgba.dimensions();
    Some(egui::IconData {
        rgba: rgba.into_raw(),
        width,
        height,
    })
}

fn write_crash_log(detail: &str) -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("migrator_crash.log"));
        }
    }
    candidates.push(std::env::temp_dir().join("migrator_crash.log"));
    candidates
        .into_iter()
        .find(|path| std::fs::write(path, detail).is_ok())
}

fn report_fatal_error(title: &str, detail: &str) {
    let log_path = write_crash_log(detail);
    let full_msg = match &log_path {
        Some(p) => format!("{detail}\n\n诊断日志已写入:\n{}", p.display()),
        None => detail.to_string(),
    };
    eprintln!("[{title}] {full_msg}");
    show_fatal_error_dialog(title, &full_msg);
}

#[cfg(target_os = "windows")]
fn show_fatal_error_dialog(title: &str, body: &str) {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;

    #[link(name = "user32")]
    extern "system" {
        fn MessageBoxW(
            hwnd: *mut std::ffi::c_void,
            text: *const u16,
            caption: *const u16,
            utype: u32,
        ) -> i32;
    }

    let text_w: Vec<u16> = OsStr::new(body).encode_wide().chain(Some(0)).collect();
    let title_w: Vec<u16> = OsStr::new(title).encode_wide().chain(Some(0)).collect();
    unsafe {
        MessageBoxW(
            std::ptr::null_mut(),
            text_w.as_ptr(),
            title_w.as_ptr(),
            0x0000_0010, // MB_OK | MB_ICONERROR
        );
    }
}

#[cfg(not(target_os = "windows"))]
fn show_fatal_error_dialog(_title: &str, _body: &str) {}

fn run_desktop_app() -> Result<(), String> {
    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("初始化多核 Tokio 运行时失败: {e}"))?,
    );

    let data_dir = resolve_writable_data_dir();
    let state_db = data_dir.join("migration_state.db");
    let store = Arc::new(
        StateStore::open(&state_db)
            .map_err(|e| format!("打开 SQLite 状态库失败 ({}): {e}", state_db.display()))?,
    );
    let registry = build_registry();
    let default_backup_dir = data_dir.join("backups");

    let mut viewport = egui::ViewportBuilder::default()
        .with_title("Hetero DB Migrator — 异构数据库高速迁移与归档工作台 (Pure Rust CPU)")
        .with_inner_size([1440.0, 900.0])
        .with_min_inner_size([1024.0, 680.0])
        .with_resizable(true);
    if let Some(icon) = load_window_icon() {
        viewport = viewport.with_icon(Arc::new(icon));
    }

    let mut settings = SoftwareBackendAppConfiguration::new();
    settings.viewport_builder = viewport;

    run_app_with_software_backend(settings, move |ctx| {
        let font_path = fonts::configure_cjk_fonts(&ctx);
        let app = DesktopApp::new(
            Arc::clone(&rt),
            Arc::clone(&store),
            Arc::clone(&registry),
            default_backup_dir.clone(),
            font_path,
        );
        app.palette().apply(&ctx);
        app
    })
    .map_err(|e| format!("原生窗口或 CPU 渲染后端启动失败: {e:?}"))
}

fn main() {
    std::panic::set_hook(Box::new(|info| {
        let loc = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "unknown".to_string());
        let detail = format!("程序运行发生未捕获异常 (Panic)\n位置: {loc}\n详情: {info}");
        report_fatal_error("Hetero DB Migrator 启动/运行异常", &detail);
    }));

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    if let Err(err) = run_desktop_app() {
        report_fatal_error("Hetero DB Migrator 启动失败", &err);
        std::process::exit(1);
    }
}
