//! Live Heterogeneous Sandbox E2E Verification Suite!
//! Runs against real PostgreSQL 16 (source + target) and MySQL 8.0 containers
//! (started via `./sandbox/up.sh` or GitHub Actions `services:`).
//!
//! Run via: `./sandbox/run_e2e_sandbox.sh`
//! Or:      `cargo test --package migrator-app --test sandbox_heterogeneous_e2e -- --ignored --nocapture --test-threads=1`

use connector_mysql::MysqlConnector;
use connector_postgres::PostgresConnector;
use connector_sqlite::SqliteConnector;
use migrator_model::{
    ColumnMappingSpec, ColumnTransform, DbKind, EnvTag, ResolvedConnectionConfig, ShardParams,
    TuningParams,
};
use migrator_orchestrator::MigrationOrchestrator;
use migrator_spi::ConnectorRegistry;
use migrator_store::StateStore;
use mysql_async::prelude::*;
use secrecy::SecretString;
use serde_json::json;
use std::env;
use std::sync::Arc;
use tempfile::TempDir;
use tokio_postgres::NoTls;

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn pg_src_cfg() -> ResolvedConnectionConfig {
    ResolvedConnectionConfig {
        id: "sandbox_pg_src".into(),
        name: "Sandbox PG Source".into(),
        db_type: DbKind::Pg,
        env_tag: EnvTag::Dev,
        readonly_lock: false,
        host: env_or("SANDBOX_PG_SRC_HOST", "127.0.0.1"),
        port: env_or("SANDBOX_PG_SRC_PORT", "25432").parse().unwrap(),
        dbname: env_or("SANDBOX_PG_SRC_DB", "bank_src"),
        user: env_or("SANDBOX_PG_SRC_USER", "postgres"),
        password: SecretString::from(env_or("SANDBOX_PG_SRC_PASS", "sandbox_pg_pass")),
        schema: "public".into(),
        options: json!({}),
    }
}

fn pg_tgt_cfg() -> ResolvedConnectionConfig {
    ResolvedConnectionConfig {
        id: "sandbox_pg_tgt".into(),
        name: "Sandbox PG Target".into(),
        db_type: DbKind::Pg,
        env_tag: EnvTag::Dev,
        readonly_lock: false,
        host: env_or("SANDBOX_PG_TGT_HOST", "127.0.0.1"),
        port: env_or("SANDBOX_PG_TGT_PORT", "25433").parse().unwrap(),
        dbname: env_or("SANDBOX_PG_TGT_DB", "bank_tgt"),
        user: env_or("SANDBOX_PG_TGT_USER", "postgres"),
        password: SecretString::from(env_or("SANDBOX_PG_TGT_PASS", "sandbox_pg_pass")),
        schema: "public".into(),
        options: json!({}),
    }
}

fn mysql_cfg() -> ResolvedConnectionConfig {
    ResolvedConnectionConfig {
        id: "sandbox_mysql".into(),
        name: "Sandbox MySQL 8.0".into(),
        db_type: DbKind::Mysql,
        env_tag: EnvTag::Dev,
        readonly_lock: false,
        host: env_or("SANDBOX_MYSQL_HOST", "127.0.0.1"),
        port: env_or("SANDBOX_MYSQL_PORT", "23306").parse().unwrap(),
        dbname: env_or("SANDBOX_MYSQL_DB", "bank_mysql"),
        user: env_or("SANDBOX_MYSQL_USER", "migrator"),
        password: SecretString::from(env_or("SANDBOX_MYSQL_PASS", "sandbox_my_pass")),
        schema: env_or("SANDBOX_MYSQL_DB", "bank_mysql"),
        options: json!({}),
    }
}

fn build_orchestrator(dir: &TempDir) -> Arc<MigrationOrchestrator> {
    let store = Arc::new(StateStore::open(dir.path().join("sandbox_state.db")).unwrap());
    let mut reg = ConnectorRegistry::new();
    reg.register(Arc::new(PostgresConnector::postgres()));
    reg.register(Arc::new(PostgresConnector::dws()));
    reg.register(Arc::new(MysqlConnector::mysql()));
    reg.register(Arc::new(SqliteConnector::new()));
    MigrationOrchestrator::new(store, Arc::new(reg))
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox (run ./sandbox/run_e2e_sandbox.sh)"]
async fn e2e_01_pg_to_pg_tier2_zero_parse_copy_and_index_lifecycle() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let src = pg_src_cfg();
    let tgt = pg_tgt_cfg();

    // Sync into pre-created table with PK + 2 secondary indexes -> verifies backup, drop, COPY, rebuild, ANALYZE!
    orch.try_acquire_run_lock().unwrap();
    let summary = Arc::clone(&orch)
        .run_db_to_db_sync(
            src.clone(),
            tgt.clone(),
            "public".into(),
            "acct_txn_detail".into(),
            "public".into(),
            "acct_txn_precreated".into(),
            ShardParams {
                mode: "HASH_MOD".into(),
                dist_column: "txn_id".into(),
                dist_shards: 8,
                dist_include_nulls: true,
                ..Default::default()
            },
            TuningParams {
                target_pre_action: "TRUNCATE".into(),
                concurrency: 4,
                drop_and_rebuild_indexes: true,
                disable_autovacuum: true,
                ..Default::default()
            },
            None,
            false,
            true,
        )
        .await
        .unwrap();
    println!("[E2E 01 Summary] {summary}");
    let snap = orch.get_telemetry_snapshot();
    assert!(snap.transfer_tier.contains("Tier 2"));
    assert_eq!(snap.rows_total, 500);

    // Exact financial reconciliation
    let recon = orch
        .run_reconciliation(
            &src,
            &tgt,
            "public",
            "acct_txn_detail",
            "public",
            "acct_txn_precreated",
            "1=1",
            &["amount".into(), "balance".into()],
        )
        .await
        .unwrap();
    assert!(recon.all_matched, "Reconciliation mismatch: {recon:?}");

    // Verify PK and secondary indexes were rebuilt on target PG
    let pg_conn = orch.registry.get(DbKind::Pg).unwrap();
    let tgt_ir = pg_conn
        .inspector()
        .inspect_table_schema(&tgt, "public", "acct_txn_precreated")
        .await
        .unwrap();
    assert!(
        !tgt_ir.constraints.is_empty(),
        "PK constraint must be rebuilt"
    );
    assert_eq!(
        tgt_ir.indexes.len(),
        2,
        "Both secondary indexes must be rebuilt"
    );
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox"]
async fn e2e_02_pg_same_instance_tier1_server_side_sql_and_numeric_fallback() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let src = pg_src_cfg();

    // Same-instance PG -> PG with non-integer VARCHAR PK in NUMERIC mode -> tests BOTH Tier 1 AND NUMERIC->HASH_MOD auto-fallback!
    orch.try_acquire_run_lock().unwrap();
    let summary = Arc::clone(&orch)
        .run_db_to_db_sync(
            src.clone(),
            src.clone(),
            "public".into(),
            "string_key_ledger".into(),
            "public".into(),
            "string_key_ledger_tier1_copy".into(),
            ShardParams {
                mode: "NUMERIC".into(),
                num_column: "ledger_code".into(), // VARCHAR! Triggers auto-fallback to HASH_MOD
                num_shards: 4,
                include_nulls: true,
                ..Default::default()
            },
            TuningParams {
                target_pre_action: "DROP_CREATE".into(),
                concurrency: 4,
                prefer_server_side_sql: true,
                ..Default::default()
            },
            None,
            false,
            true,
        )
        .await
        .unwrap();
    println!("[E2E 02 Summary] {summary}");
    let snap = orch.get_telemetry_snapshot();
    assert!(snap.transfer_tier.contains("Tier 1"));

    let recon = orch
        .run_reconciliation(
            &src,
            &src,
            "public",
            "string_key_ledger",
            "public",
            "string_key_ledger_tier1_copy",
            "1=1",
            &["total_amt".into()],
        )
        .await
        .unwrap();
    assert!(recon.all_matched, "Tier 1 recon mismatch: {recon:?}");
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox"]
async fn e2e_03_heterogeneous_pg_to_mysql_tier3_with_banking_masking() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let src = pg_src_cfg();
    let tgt = mysql_cfg();

    orch.try_acquire_run_lock().unwrap();
    let summary = Arc::clone(&orch)
        .run_db_to_db_sync(
            src.clone(),
            tgt.clone(),
            "public".into(),
            "acct_txn_detail".into(),
            tgt.dbname.clone(),
            "pg_to_mysql_txns".into(),
            ShardParams {
                mode: "NUMERIC".into(),
                num_column: "txn_id".into(),
                num_shards: 5,
                include_nulls: false,
                ..Default::default()
            },
            TuningParams {
                target_pre_action: "DROP_CREATE".into(),
                concurrency: 3,
                ..Default::default()
            },
            Some(vec![
                ColumnMappingSpec {
                    source_col: "txn_id".into(),
                    target_col: "txn_id".into(),
                    transform: ColumnTransform::None,
                },
                ColumnMappingSpec {
                    source_col: "acct_no".into(),
                    target_col: "acct_no".into(),
                    transform: ColumnTransform::MaskBankCard,
                },
                ColumnMappingSpec {
                    source_col: "cust_name".into(),
                    target_col: "cust_name".into(),
                    transform: ColumnTransform::MaskName,
                },
                ColumnMappingSpec {
                    source_col: "mobile".into(),
                    target_col: "mobile".into(),
                    transform: ColumnTransform::MaskPhone,
                },
                ColumnMappingSpec {
                    source_col: "amount".into(),
                    target_col: "amount".into(),
                    transform: ColumnTransform::None,
                },
                ColumnMappingSpec {
                    source_col: "balance".into(),
                    target_col: "balance".into(),
                    transform: ColumnTransform::None,
                },
                ColumnMappingSpec {
                    source_col: "is_vip".into(),
                    target_col: "is_vip".into(),
                    transform: ColumnTransform::None,
                },
                ColumnMappingSpec {
                    source_col: "txn_time".into(),
                    target_col: "txn_time".into(),
                    transform: ColumnTransform::None,
                },
                ColumnMappingSpec {
                    source_col: "memo".into(),
                    target_col: "memo".into(),
                    transform: ColumnTransform::None,
                },
            ]),
            false,
            true,
        )
        .await
        .unwrap();
    println!("[E2E 03 PG->MySQL Summary] {summary}");
    assert!(orch
        .get_telemetry_snapshot()
        .transfer_tier
        .contains("Tier 3"));

    // Cross-DB Financial Reconciliation (PG vs MySQL!)
    let recon = orch
        .run_reconciliation(
            &src,
            &tgt,
            "public",
            "acct_txn_detail",
            &tgt.dbname,
            "pg_to_mysql_txns",
            "1=1",
            &["amount".into(), "balance".into()],
        )
        .await
        .unwrap();
    assert!(
        recon.all_matched,
        "PG->MySQL reconciliation mismatch: {recon:?}"
    );

    // Spot-check masked Chinese names, phones, bank cards, and multiline Emoji text directly in MySQL
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(tgt.host.clone())
        .tcp_port(tgt.port)
        .user(Some(tgt.user.clone()))
        .pass(Some(tgt.password_plaintext().to_string()))
        .db_name(Some(tgt.dbname.clone()));
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let row: (String, String, String, String) = conn
        .query_first(
            "SELECT acct_no, cust_name, mobile, memo FROM pg_to_mysql_txns WHERE txn_id = 7;",
        )
        .await
        .unwrap()
        .unwrap();
    let _ = conn.disconnect().await;

    assert!(row.0.contains("******"), "Bank card not masked: {}", row.0);
    assert!(row.1.ends_with('*'), "Name not masked: {}", row.1);
    assert!(row.2.contains("****"), "Mobile not masked: {}", row.2);
    assert!(
        row.3.contains('\n') && row.3.contains('🏦'),
        "Multiline/Emoji damaged: {}",
        row.3
    );
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox"]
async fn e2e_04_heterogeneous_mysql_to_pg_tier3_crc32_sharding() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let src = mysql_cfg();
    let tgt = pg_tgt_cfg();

    orch.try_acquire_run_lock().unwrap();
    let summary = Arc::clone(&orch)
        .run_db_to_db_sync(
            src.clone(),
            tgt.clone(),
            src.dbname.clone(),
            "mysql_orders".into(),
            "public".into(),
            "mysql_to_pg_orders".into(),
            ShardParams {
                mode: "HASH_MOD".into(),
                dist_column: "customer_code".into(),
                dist_shards: 6,
                dist_include_nulls: true,
                ..Default::default()
            },
            TuningParams {
                target_pre_action: "DROP_CREATE".into(),
                concurrency: 3,
                ..Default::default()
            },
            None,
            false,
            true,
        )
        .await
        .unwrap();
    println!("[E2E 04 MySQL->PG Summary] {summary}");

    let recon = orch
        .run_reconciliation(
            &src,
            &tgt,
            &src.dbname,
            "mysql_orders",
            "public",
            "mysql_to_pg_orders",
            "1=1",
            &["order_amount".into()],
        )
        .await
        .unwrap();
    assert!(
        recon.all_matched,
        "MySQL->PG reconciliation mismatch: {recon:?}"
    );

    // Verify multiline Emoji + JSON survived MySQL -> PG COPY intact
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} dbname={} user={} password={}",
            tgt.host,
            tgt.port,
            tgt.dbname,
            tgt.user,
            tgt.password_plaintext()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let row = client
        .query_one(
            "SELECT notes, extra_json::text FROM public.mysql_to_pg_orders WHERE order_id = 9;",
            &[],
        )
        .await
        .unwrap();
    let notes: String = row.get(0);
    let extra_json: String = row.get(1);
    assert!(notes.contains('\n') && notes.contains('🏦'));
    assert!(extra_json.contains("COUNTER"));
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox"]
async fn e2e_05_cross_engine_archive_mysql_to_zstd_to_pg_and_resume_guard() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let mysql = mysql_cfg();
    let pg = pg_tgt_cfg();
    let backup_dir = dir.path().join("mysql_zst_backup");

    // 1. Export MySQL -> Local Zstd Archive
    orch.try_acquire_run_lock().unwrap();
    let bk_summary = Arc::clone(&orch)
        .run_backup_to_local(
            mysql.clone(),
            mysql.dbname.clone(),
            "mysql_orders".into(),
            backup_dir.to_string_lossy().to_string(),
            ShardParams {
                mode: "NUMERIC".into(),
                num_column: "order_id".into(),
                num_shards: 4,
                include_nulls: false,
                ..Default::default()
            },
            TuningParams {
                concurrency: 2,
                archive_format: Some("csv_zst".into()),
                ..Default::default()
            },
            false,
            true,
        )
        .await
        .unwrap();
    println!("[E2E 05 Backup] {bk_summary}");
    assert!(backup_dir.join("manifest.json").is_file());

    // 2. Restore Local Zstd Archive -> PostgreSQL
    orch.try_acquire_run_lock().unwrap();
    let rs_summary = Arc::clone(&orch)
        .run_restore_from_local(
            pg.clone(),
            "public".into(),
            "restored_from_mysql_zst".into(),
            backup_dir.to_string_lossy().to_string(),
            TuningParams {
                concurrency: 2,
                target_pre_action: "DROP_CREATE".into(),
                ..Default::default()
            },
            false,
            true,
        )
        .await
        .unwrap();
    println!("[E2E 05 Restore] {rs_summary}");

    let recon = orch
        .run_reconciliation(
            &mysql,
            &pg,
            &mysql.dbname,
            "mysql_orders",
            "public",
            "restored_from_mysql_zst",
            "1=1",
            &["order_amount".into()],
        )
        .await
        .unwrap();
    assert!(
        recon.all_matched,
        "MySQL->Zstd->PG recon mismatch: {recon:?}"
    );

    // 3. Verify Server Radar & WAL Lag Probe work cleanly on both PG and MySQL
    let pg_c = orch.registry.get(DbKind::Pg).unwrap();
    let _pg_sessions = pg_c
        .session_radar()
        .unwrap()
        .query_active_sessions(&pg, true)
        .await
        .unwrap();
    let _wal = pg_c
        .lag_probe()
        .unwrap()
        .check_lag_bytes(&pg)
        .await
        .unwrap();

    let my_c = orch.registry.get(DbKind::Mysql).unwrap();
    let _my_sessions = my_c
        .session_radar()
        .unwrap()
        .query_active_sessions(&mysql, true)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox"]
async fn e2e_06_resume_skips_truncate_and_dws_dialect_compat() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let src = pg_src_cfg();
    let mut tgt = pg_tgt_cfg();
    // Exercise DWS dialect connector (auto-fallback DDL when target is vanilla PG)
    tgt.db_type = DbKind::Dws;

    let shard_params = ShardParams {
        mode: "NUMERIC".into(),
        num_column: "txn_id".into(),
        num_shards: 4,
        include_nulls: false,
        ..Default::default()
    };

    // 1. Run full sync first using DWS target connector -> auto-creates table with fallback DDL!
    orch.try_acquire_run_lock().unwrap();
    Arc::clone(&orch)
        .run_db_to_db_sync(
            src.clone(),
            tgt.clone(),
            "public".into(),
            "acct_txn_detail".into(),
            "public".into(),
            "resume_guard_test_tbl".into(),
            shard_params.clone(),
            TuningParams {
                target_pre_action: "DROP_CREATE".into(),
                concurrency: 2,
                ..Default::default()
            },
            None,
            false,
            true,
        )
        .await
        .unwrap();

    // 2. Simulate shard #4 having failed in a previous run (delete shard #4's rows from target & mark shard #4 FAILED in SQLite)
    let job_id = orch.get_telemetry_snapshot().job_id;
    let shards = orch.store.get_job_shards(&job_id).unwrap();
    assert_eq!(shards.len(), 4);
    let shard4_where = shards[3].where_clause.clone();
    orch.store
        .update_shard_status(&job_id, 4, "FAILED", 0, 0, 0.1, "Simulated crash", "")
        .unwrap();

    {
        let (client, connection) = tokio_postgres::connect(
            &format!(
                "host={} port={} dbname={} user={} password={}",
                tgt.host,
                tgt.port,
                tgt.dbname,
                tgt.user,
                tgt.password_plaintext()
            ),
            NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!(
                "DELETE FROM public.resume_guard_test_tbl WHERE {shard4_where};"
            ))
            .await
            .unwrap();
    }

    // 3. Resume job with target_pre_action = TRUNCATE -> MUST SKIP TRUNCATE because shards 1..3 are SUCCESS!
    orch.try_acquire_run_lock().unwrap();
    let resume_summary = Arc::clone(&orch)
        .run_db_to_db_sync(
            src.clone(),
            tgt.clone(),
            "public".into(),
            "acct_txn_detail".into(),
            "public".into(),
            "resume_guard_test_tbl".into(),
            shard_params,
            TuningParams {
                target_pre_action: "TRUNCATE".into(), // Must be skipped on resume!
                concurrency: 2,
                ..Default::default()
            },
            None,
            true,
            false, // force_new = false -> RESUME!
        )
        .await
        .unwrap();
    println!("[E2E 06 Resume Summary] {resume_summary}");

    // If TRUNCATE had NOT been skipped, rows from shards 1..3 would be gone (only ~125 rows would remain).
    // Exact 500 rows + exact SUM proves TRUNCATE was skipped and only shard #4 was re-transferred!
    let mut pg_tgt = pg_tgt_cfg();
    pg_tgt.db_type = DbKind::Pg;
    let recon = orch
        .run_reconciliation(
            &src,
            &pg_tgt,
            "public",
            "acct_txn_detail",
            "public",
            "resume_guard_test_tbl",
            "1=1",
            &["amount".into()],
        )
        .await
        .unwrap();
    assert!(
        recon.all_matched,
        "Resume guard failed — TRUNCATE may have wiped completed shards! {recon:?}"
    );
}

#[tokio::test]
#[ignore = "requires live Docker heterogeneous sandbox"]
async fn e2e_07_force_abort_pqcancel_rolls_back_and_resets_pending() {
    let dir = TempDir::new().unwrap();
    let orch = build_orchestrator(&dir);
    let src = pg_src_cfg();
    let tgt = pg_tgt_cfg();

    orch.try_acquire_run_lock().unwrap();
    let orch_bg = Arc::clone(&orch);
    let src_bg = src.clone();
    let tgt_bg = tgt.clone();

    // Custom WHERE containing `pg_sleep(5)` keeps the PG source query active long enough to cancel via PQcancel!
    let handle = tokio::spawn(async move {
        orch_bg
            .run_db_to_db_sync(
                src_bg,
                tgt_bg,
                "public".into(),
                "acct_txn_detail".into(),
                "public".into(),
                "force_abort_test_tbl".into(),
                ShardParams {
                    mode: "CUSTOM".into(),
                    custom_where: "txn_id <= 10 AND pg_sleep(5) IS NOT NULL".into(),
                    ..Default::default()
                },
                TuningParams {
                    target_pre_action: "DROP_CREATE".into(),
                    concurrency: 1,
                    ..Default::default()
                },
                None,
                false,
                true,
            )
            .await
    });

    // Wait briefly until the shard is RUNNING, then fire Force Abort!
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    let t_abort = std::time::Instant::now();
    orch.request_force_abort();

    let summary = handle.await.unwrap().unwrap();
    let abort_elapsed = t_abort.elapsed().as_secs_f64();
    println!("[E2E 07 Force Abort in {abort_elapsed:.2}s] {summary}");
    assert!(
        abort_elapsed < 3.5,
        "PQcancel force abort should terminate well before the 5s pg_sleep!"
    );

    let job_id = orch.get_telemetry_snapshot().job_id;
    let shards = orch.store.get_job_shards(&job_id).unwrap();
    assert_eq!(shards.len(), 1);
    assert_eq!(
        shards[0].status, "PENDING",
        "Force-aborted shard must reset to PENDING for clean resume, got {}",
        shards[0].status
    );

    // Target table must have 0 committed rows due to clean rollback
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} dbname={} user={} password={}",
            tgt.host,
            tgt.port,
            tgt.dbname,
            tgt.user,
            tgt.password_plaintext()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let cnt: i64 = client
        .query_one(
            "SELECT COUNT(*)::bigint FROM public.force_abort_test_tbl;",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        cnt, 0,
        "Uncommitted aborted shard must leave 0 rows on target"
    );
}
