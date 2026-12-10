//! Hetero DB Migrator (Rust) Single-File Binary Entry Point.
//! Supports:
//! - Default / `serve`: Local 127.0.0.1 BFF + embedded Web Workbench (`--port`, `--browser`, `--no-open`)
//! - `run --job <file.toml>`: Headless CLI batch execution for enterprise schedulers
//! - `diff`: Cross-DB schema diff & ALTER script generation
//! - `recon`: Cross-DB COUNT/SUM financial reconciliation

use clap::{Parser, Subcommand};
use connector_mysql::MysqlConnector;
use connector_postgres::PostgresConnector;
use connector_sqlite::SqliteConnector;
use migrator_model::{ColumnMappingSpec, ConnectionRef, JobMode, ShardParams, TuningParams};
use migrator_orchestrator::MigrationOrchestrator;
use migrator_server::{bind_local_server, AppState};
use migrator_spi::ConnectorRegistry;
use migrator_store::StateStore;
use migrator_type_system::compute_schema_diff;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "migrator-app",
    version,
    about = "Hetero DB Migrator (Rust) — 异构数据库高速迁移、归档与核对工作台"
)]
struct Cli {
    /// SQLite 状态库路径（默认位于程序同目录 migration_state.db）
    #[arg(long, global = true)]
    state_db: Option<PathBuf>,

    /// 本地服务监听端口（默认 0 自动分配空闲端口）
    #[arg(long, default_value_t = 0)]
    port: u16,

    /// 仅启动本地服务，不自动打开浏览器
    #[arg(long)]
    no_open: bool,

    /// 使用系统默认浏览器打开工作台（兼容 v5 参数）
    #[arg(long)]
    browser: bool,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// 启动本地 127.0.0.1 Web 工作台服务
    Serve {
        #[arg(long, default_value_t = 0)]
        port: u16,
        #[arg(long)]
        no_open: bool,
    },
    /// 无头 CLI 模式执行 TOML 迁移作业配置（适合定时调度与 CI 冒烟测试）
    Run {
        #[arg(long)]
        job: PathBuf,
        #[arg(long)]
        force_new: bool,
        #[arg(long)]
        retry_failed_only: bool,
    },
    /// 跨库数据一致性轧差核对 (COUNT + SUM)
    Recon {
        #[arg(long)]
        src_conn: String,
        #[arg(long, default_value = "public")]
        src_schema: String,
        #[arg(long)]
        src_table: String,
        #[arg(long)]
        tgt_conn: String,
        #[arg(long, default_value = "public")]
        tgt_schema: String,
        #[arg(long)]
        tgt_table: String,
        #[arg(long, default_value = "1=1")]
        where_filter: String,
        #[arg(long, value_delimiter = ',')]
        sum_cols: Vec<String>,
    },
    /// 跨库表结构差异比对并输出 ALTER 脚本
    Diff {
        #[arg(long)]
        src_conn: String,
        #[arg(long, default_value = "public")]
        src_schema: String,
        #[arg(long)]
        src_table: String,
        #[arg(long)]
        tgt_conn: String,
        #[arg(long, default_value = "public")]
        tgt_schema: String,
        #[arg(long)]
        tgt_table: String,
    },
}

#[derive(Debug, Deserialize)]
struct CliJobFile {
    #[serde(default = "default_job_mode")]
    job_mode: String,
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
    #[serde(default)]
    column_mappings: Vec<ColumnMappingSpec>,
}

fn default_job_mode() -> String {
    "DB_SYNC".to_string()
}

pub fn build_default_registry() -> ConnectorRegistry {
    let mut reg = ConnectorRegistry::new();
    reg.register(Arc::new(PostgresConnector::postgres()));
    reg.register(Arc::new(PostgresConnector::dws()));
    reg.register(Arc::new(PostgresConnector::kingbase()));
    reg.register(Arc::new(MysqlConnector::mysql()));
    reg.register(Arc::new(MysqlConnector::mariadb()));
    reg.register(Arc::new(MysqlConnector::tidb()));
    reg.register(Arc::new(MysqlConnector::oceanbase_mysql()));
    reg.register(Arc::new(SqliteConnector::new()));
    reg
}

fn resolve_default_state_db(cli_opt: Option<PathBuf>) -> PathBuf {
    if let Some(p) = cli_opt {
        return p;
    }
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join("migration_state.db")
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "migrator_app=info,migrator_server=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let db_path = resolve_default_state_db(cli.state_db);
    let store = match StateStore::open(&db_path) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("[FATAL] 无法初始化状态库 {}: {e}", db_path.display());
            std::process::exit(1);
        }
    };
    let registry = Arc::new(build_default_registry());

    match cli.command {
        None => run_serve(cli.port, cli.no_open, store, registry).await,
        Some(Commands::Serve { port, no_open }) => {
            run_serve(
                if port != 0 { port } else { cli.port },
                no_open || cli.no_open,
                store,
                registry,
            )
            .await
        }
        Some(Commands::Run {
            job,
            force_new,
            retry_failed_only,
        }) => {
            let content = match std::fs::read_to_string(&job) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("[ERROR] 读取作业配置失败 {}: {e}", job.display());
                    std::process::exit(1);
                }
            };
            let spec: CliJobFile = match toml::from_str(&content) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[ERROR] 解析 TOML 配置失败: {e}");
                    std::process::exit(1);
                }
            };
            let orch = MigrationOrchestrator::new(Arc::clone(&store), Arc::clone(&registry));
            if let Err(e) = orch.try_acquire_run_lock() {
                eprintln!("[ERROR] {e}");
                std::process::exit(1);
            }
            let mode = JobMode::parse_loose(&spec.job_mode);
            let res = match mode {
                JobMode::DbSync => {
                    let src_cfg = store.resolve_connection_ref(&spec.source).unwrap();
                    let tgt_cfg = store.resolve_connection_ref(&spec.target).unwrap();
                    orch.run_db_to_db_sync(
                        src_cfg,
                        tgt_cfg,
                        spec.source_schema,
                        spec.source_table,
                        spec.target_schema,
                        spec.target_table,
                        spec.shard_params,
                        spec.tuning_params,
                        (!spec.column_mappings.is_empty()).then_some(spec.column_mappings),
                        retry_failed_only,
                        force_new,
                    )
                    .await
                }
                JobMode::LocalBackup => {
                    let src_cfg = store.resolve_connection_ref(&spec.source).unwrap();
                    orch.run_backup_to_local(
                        src_cfg,
                        spec.source_schema,
                        spec.source_table,
                        spec.local_dir,
                        spec.shard_params,
                        spec.tuning_params,
                        retry_failed_only,
                        force_new,
                    )
                    .await
                }
                JobMode::LocalRestore => {
                    let tgt_cfg = store.resolve_connection_ref(&spec.target).unwrap();
                    orch.run_restore_from_local(
                        tgt_cfg,
                        spec.target_schema,
                        spec.target_table,
                        spec.local_dir,
                        spec.tuning_params,
                        retry_failed_only,
                        force_new,
                    )
                    .await
                }
            };

            match res {
                Ok(summary) => {
                    println!("{summary}");
                    std::process::exit(0);
                }
                Err(e) => {
                    eprintln!("[FAILED] {e}");
                    std::process::exit(1);
                }
            }
        }
        Some(Commands::Recon {
            src_conn,
            src_schema,
            src_table,
            tgt_conn,
            tgt_schema,
            tgt_table,
            where_filter,
            sum_cols,
        }) => {
            let orch = MigrationOrchestrator::new(Arc::clone(&store), Arc::clone(&registry));
            let s_cfg = store
                .resolve_connection_ref(&ConnectionRef {
                    conn_id: Some(src_conn),
                    ..Default::default()
                })
                .unwrap();
            let t_cfg = store
                .resolve_connection_ref(&ConnectionRef {
                    conn_id: Some(tgt_conn),
                    ..Default::default()
                })
                .unwrap();
            match orch
                .run_reconciliation(
                    &s_cfg,
                    &t_cfg,
                    &src_schema,
                    &src_table,
                    &tgt_schema,
                    &tgt_table,
                    &where_filter,
                    &sum_cols,
                )
                .await
            {
                Ok(rep) => {
                    println!("{}", serde_json::to_string_pretty(&rep).unwrap());
                    std::process::exit(if rep.all_matched { 0 } else { 2 });
                }
                Err(e) => {
                    eprintln!("[ERROR] {e}");
                    std::process::exit(1);
                }
            }
        }
        Some(Commands::Diff {
            src_conn,
            src_schema,
            src_table,
            tgt_conn,
            tgt_schema,
            tgt_table,
        }) => {
            let s_cfg = store
                .resolve_connection_ref(&ConnectionRef {
                    conn_id: Some(src_conn),
                    ..Default::default()
                })
                .unwrap();
            let t_cfg = store
                .resolve_connection_ref(&ConnectionRef {
                    conn_id: Some(tgt_conn),
                    ..Default::default()
                })
                .unwrap();
            let s_c = registry.get(s_cfg.db_type).unwrap();
            let t_c = registry.get(t_cfg.db_type).unwrap();
            let s_ir = s_c
                .inspector()
                .inspect_table_schema(&s_cfg, &src_schema, &src_table)
                .await
                .unwrap();
            let t_ir = t_c
                .inspector()
                .inspect_table_schema(&t_cfg, &tgt_schema, &tgt_table)
                .await
                .unwrap();
            let diff = compute_schema_diff(&s_ir, &t_ir, t_cfg.db_type);
            println!("{}", serde_json::to_string_pretty(&diff).unwrap());
        }
    }
}

async fn run_serve(
    port: u16,
    no_open: bool,
    store: Arc<StateStore>,
    registry: Arc<ConnectorRegistry>,
) {
    let state = AppState::new(store, registry);
    let (listener, addr, router) = match bind_local_server(port, state).await {
        Ok(x) => x,
        Err(e) => {
            eprintln!("[FATAL] 无法绑定本地端口 127.0.0.1:{port}: {e}");
            std::process::exit(1);
        }
    };
    let url = format!("http://{addr}");
    println!("[Hetero DB Migrator] 本地工作台已启动: {url}");

    if !no_open {
        let _ = open::that(&url);
    }

    let server = axum::serve(listener, router).with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
        println!("\n[Hetero DB Migrator] 收到退出信号，正在优雅关闭本地服务...");
    });
    if let Err(e) = server.await {
        eprintln!("[ERROR] 服务异常退出: {e}");
        std::process::exit(1);
    }
}
