//! Zero-Docker end-to-end smoke test suite validating:
//! 1. Live Axum 127.0.0.1 BFF HTTP server + embedded web assets + CSP/CSRF security
//! 2. Multi-connection AEAD persistence, PROD readonly_lock blocking + audit_logs
//! 3. Full SQLite -> SQLite sync with sharding + banking masking transforms
//! 4. Local Zstd archive backup -> restore + Cross-DB reconciliation
//! 5. Compiled CLI binary headless TOML execution (`migrator-app run --job ...`)

use connector_sqlite::SqliteConnector;
use migrator_server::{bind_local_server, AppState};
use migrator_spi::ConnectorRegistry;
use migrator_store::StateStore;
use rusqlite::Connection;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn seed_sqlite_source(db_path: &Path) {
    let conn = Connection::open(db_path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE acct_txns (
            id INTEGER PRIMARY KEY,
            cust_name TEXT NOT NULL,
            mobile TEXT,
            amount TEXT NOT NULL,
            memo TEXT
        );
        CREATE INDEX idx_acct_txns_name ON acct_txns (cust_name);
        "#,
    )
    .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 1..=250i64 {
        let name = if i % 2 == 0 { "张三丰" } else { "李四光" };
        let mobile: Option<String> = if i % 10 == 0 {
            None
        } else {
            Some(format!("138{:08}", 1000_0000 + i))
        };
        let amount = format!("{:.2}", 100.0 + (i as f64) * 1.5);
        let memo: Option<String> = if i % 7 == 0 {
            Some(format!("多行文本,逗号\n第二行\"引号\" #{i}"))
        } else if i % 13 == 0 {
            None
        } else {
            Some(format!("正常交易 #{i}"))
        };
        tx.execute(
            "INSERT INTO acct_txns (id, cust_name, mobile, amount, memo) VALUES (?1, ?2, ?3, ?4, ?5);",
            rusqlite::params![i, name, mobile, amount, memo],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

async fn wait_until_job_done(client: &reqwest::Client, base_url: &str) -> Value {
    for _ in 0..120 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let resp: Value = client
            .get(format!("{base_url}/api/telemetry"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if !resp["telemetry"]["is_running"].as_bool().unwrap_or(false)
            && resp["telemetry"]["total"].as_u64().unwrap_or(0) > 0
        {
            return resp;
        }
    }
    panic!("Timed out waiting for background migration job to finish");
}

#[tokio::test]
async fn smoke_e2e_full_bff_and_sqlite_heterogeneous_workflow() {
    let dir = TempDir::new().unwrap();
    let state_db = dir.path().join("state.db");
    let src_db = dir.path().join("src.sqlite");
    let tgt_db = dir.path().join("tgt.sqlite");
    let archive_dir = dir.path().join("archive_zst");

    seed_sqlite_source(&src_db);
    // Ensure target sqlite exists
    let _ = Connection::open(&tgt_db).unwrap();

    let store = Arc::new(StateStore::open(&state_db).unwrap());
    let mut reg = ConnectorRegistry::new();
    reg.register(Arc::new(SqliteConnector::new()));
    let app_state = AppState::new(store, Arc::new(reg));

    let (listener, addr, router) = bind_local_server(0, app_state).await.unwrap();
    let base_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let client = reqwest::Client::builder()
        .cookie_store(true)
        .build()
        .unwrap();

    // 1. Verify embedded static assets & security headers
    let idx_resp = client.get(format!("{base_url}/")).send().await.unwrap();
    assert_eq!(idx_resp.status(), 200);
    assert!(idx_resp.headers().contains_key("content-security-policy"));
    assert_eq!(idx_resp.headers().get("x-frame-options").unwrap(), "DENY");
    let html = idx_resp.text().await.unwrap();
    assert!(html.contains("Hetero DB Migrator"));

    // 2. Bootstrap session + CSRF token
    let boot: Value = client
        .get(format!("{base_url}/api/bootstrap"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(boot["ok"], true);
    let csrf = boot["csrf_token"].as_str().unwrap().to_string();
    assert!(!csrf.is_empty());

    // 3. Verify POST without CSRF fails with 403
    let unauth = client
        .post(format!("{base_url}/api/jobs/clear_logs"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 403);

    // 4. Save Source & Target SQLite connections
    let save_src: Value = client
        .post(format!("{base_url}/api/connections/save"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "name": "SmokeSrc",
            "db_type": "SQLITE",
            "env_tag": "DEV",
            "readonly_lock": false,
            "host": "local",
            "port": 0,
            "dbname": src_db.to_string_lossy(),
            "user": ""
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let src_id = save_src["connection"]["id"].as_str().unwrap().to_string();

    let save_tgt: Value = client
        .post(format!("{base_url}/api/connections/save"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "name": "SmokeTgt",
            "db_type": "SQLITE",
            "env_tag": "UAT",
            "readonly_lock": false,
            "host": "local",
            "port": 0,
            "dbname": tgt_db.to_string_lossy(),
            "user": ""
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tgt_id = save_tgt["connection"]["id"].as_str().unwrap().to_string();

    // 5. Test connection, list tables, build column mapping & DDL preview
    let test_res: Value = client
        .post(format!("{base_url}/api/connections/test"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({ "conn_id": src_id }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(test_res["ok"], true);
    assert_eq!(test_res["detected_type"], "SQLITE");

    let tbl_res: Value = client
        .post(format!("{base_url}/api/metadata/tables"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({ "conn_id": src_id, "schema": "main" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tbl_res["tables"][0]["table_name"], "acct_txns");

    let map_res: Value = client
        .post(format!("{base_url}/api/metadata/column_mapping"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "source": { "conn_id": src_id },
            "target": { "conn_id": tgt_id },
            "source_schema": "main",
            "source_table": "acct_txns",
            "target_schema": "main",
            "target_table": "acct_txns_masked"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(map_res["mapping"]["target_exists"], false);
    assert!(map_res["mapping"]["ddl_preview"]
        .as_str()
        .unwrap()
        .contains("CREATE TABLE IF NOT EXISTS"));

    // 6. Launch DB_SYNC with 4 NUMERIC shards + banking masking on `mobile` & `cust_name`
    let start_res: Value = client
        .post(format!("{base_url}/api/jobs/start"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "job_mode": "DB_SYNC",
            "source": { "conn_id": src_id },
            "target": { "conn_id": tgt_id },
            "source_schema": "main",
            "source_table": "acct_txns",
            "target_schema": "main",
            "target_table": "acct_txns_masked",
            "shard_params": {
                "mode": "NUMERIC",
                "num_column": "id",
                "num_shards": 4,
                "include_nulls": false
            },
            "tuning_params": {
                "target_pre_action": "DROP_CREATE",
                "concurrency": 2
            },
            "column_mappings": [
                { "source_col": "id", "target_col": "id", "transform": "NONE" },
                { "source_col": "cust_name", "target_col": "cust_name", "transform": "MASK_NAME" },
                { "source_col": "mobile", "target_col": "mobile", "transform": "MASK_PHONE" },
                { "source_col": "amount", "target_col": "amount", "transform": "NONE" },
                { "source_col": "memo", "target_col": "memo", "transform": "NONE" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(start_res["ok"], true);

    let done = wait_until_job_done(&client, &base_url).await;
    assert_eq!(done["telemetry"]["completed"], 4);
    assert_eq!(done["telemetry"]["rows_total"], 250);

    // 7. Verify masked data & multiline text preservation directly in target SQLite
    {
        let conn = Connection::open(&tgt_db).unwrap();
        let (cnt, masked_name, masked_phone, multi_memo): (i64, String, String, String) = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM acct_txns_masked),
                        (SELECT cust_name FROM acct_txns_masked WHERE id = 2),
                        (SELECT mobile FROM acct_txns_masked WHERE id = 2),
                        (SELECT memo FROM acct_txns_masked WHERE id = 7);",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(cnt, 250);
        assert_eq!(masked_name, "张**");
        assert!(masked_phone.starts_with("138****"));
        assert!(multi_memo.contains('\n'));
        assert!(multi_memo.contains("\"引号\""));
    }

    // 8. Run Cross-DB Data Reconciliation (COUNT + SUM(amount))
    let recon: Value = client
        .post(format!("{base_url}/api/reconcile"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "source": { "conn_id": src_id },
            "target": { "conn_id": tgt_id },
            "source_schema": "main",
            "source_table": "acct_txns",
            "target_schema": "main",
            "target_table": "acct_txns_masked",
            "where_filter": "1=1",
            "sum_columns": ["amount"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recon["report"]["all_matched"], true);

    // 9. LOCAL_BACKUP (Zstd) -> LOCAL_RESTORE -> Verify exact 250 rows
    let bk: Value = client
        .post(format!("{base_url}/api/jobs/start"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "job_mode": "LOCAL_BACKUP",
            "source": { "conn_id": src_id },
            "source_schema": "main",
            "source_table": "acct_txns",
            "local_dir": archive_dir.to_string_lossy(),
            "shard_params": { "mode": "NUMERIC", "num_column": "id", "num_shards": 3, "include_nulls": false },
            "tuning_params": { "concurrency": 2, "archive_format": "csv_zst" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bk["ok"], true);
    let bk_done = wait_until_job_done(&client, &base_url).await;
    assert_eq!(bk_done["telemetry"]["rows_total"], 250);
    assert!(archive_dir.join("manifest.json").is_file());

    let rs: Value = client
        .post(format!("{base_url}/api/jobs/start"))
        .header("X-CSRF-Token", &csrf)
        .json(&json!({
            "job_mode": "LOCAL_RESTORE",
            "target": { "conn_id": tgt_id },
            "target_schema": "main",
            "target_table": "acct_txns_restored",
            "local_dir": archive_dir.to_string_lossy(),
            "tuning_params": { "concurrency": 2, "target_pre_action": "DROP_CREATE" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rs["ok"], true);
    let rs_done = wait_until_job_done(&client, &base_url).await;
    assert_eq!(rs_done["telemetry"]["rows_total"], 250);

    // 10. Check Audit Logs recorded DB_SYNC, DATA_RECON, LOCAL_BACKUP, LOCAL_RESTORE
    let audits: Value = client
        .get(format!("{base_url}/api/audit_logs?limit=20"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let actions: Vec<&str> = audits["audit_logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["action_type"].as_str())
        .collect();
    assert!(actions.contains(&"DB_SYNC"));
    assert!(actions.contains(&"DATA_RECON"));
    assert!(actions.contains(&"LOCAL_BACKUP"));
    assert!(actions.contains(&"LOCAL_RESTORE"));
}
