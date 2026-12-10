use crate::CredentialVault;
use chrono::Local;
use migrator_model::{
    AuditLogRecord, ColumnMappingSpec, ConnectionRef, ConnectionSummary, DbKind, EnvTag,
    IndexBackupPayload, JobRecord, MigratorError, MigratorResult, ResolvedConnectionConfig,
    SaveConnectionRequest, ShardRecord,
};
use rusqlite::{params, Connection, OptionalExtension};
use secrecy::SecretString;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use uuid::Uuid;

pub struct StateStore {
    db_path: PathBuf,
    app_dir: PathBuf,
    conn: Mutex<Connection>,
    vault: CredentialVault,
}

impl StateStore {
    pub fn open(db_path: impl AsRef<Path>) -> MigratorResult<Self> {
        let db_path = db_path.as_ref().to_path_buf();
        let app_dir = db_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        fs::create_dir_all(&app_dir)?;

        let vault = CredentialVault::open(&app_dir)?;
        let conn = Connection::open(&db_path)
            .map_err(|e| MigratorError::Storage(format!("打开 SQLite 失败: {e}")))?;
        conn.busy_timeout(Duration::from_secs(30))
            .map_err(|e| MigratorError::Storage(format!("设置 SQLite busy_timeout 失败: {e}")))?;

        let store = Self {
            db_path,
            app_dir,
            conn: Mutex::new(conn),
            vault,
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn app_dir(&self) -> &Path {
        &self.app_dir
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    fn now_iso() -> String {
        Local::now().format("%Y-%m-%dT%H:%M:%S").to_string()
    }

    fn init_schema(&self) -> MigratorResult<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;

            CREATE TABLE IF NOT EXISTS saved_connections (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                db_type TEXT NOT NULL DEFAULT 'PG',
                env_tag TEXT NOT NULL DEFAULT 'DEV',
                readonly_lock INTEGER NOT NULL DEFAULT 0,
                host TEXT NOT NULL,
                port INTEGER NOT NULL DEFAULT 5432,
                dbname TEXT NOT NULL,
                user TEXT NOT NULL,
                password_enc TEXT NOT NULL DEFAULT '',
                schema_name TEXT NOT NULL DEFAULT 'public',
                options_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS app_kv_settings (
                setting_key TEXT PRIMARY KEY,
                setting_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS migration_jobs (
                job_id TEXT PRIMARY KEY,
                job_type TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                source_table TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                target_table TEXT NOT NULL,
                local_dir TEXT DEFAULT '',
                shard_mode TEXT NOT NULL,
                total_shards INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS migration_shards (
                job_id TEXT NOT NULL,
                shard_id INTEGER NOT NULL,
                where_clause TEXT NOT NULL,
                status TEXT NOT NULL,
                rows_transferred INTEGER DEFAULT 0,
                bytes_transferred INTEGER DEFAULT 0,
                duration_sec REAL DEFAULT 0.0,
                error_msg TEXT DEFAULT '',
                file_path TEXT DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (job_id, shard_id)
            );

            CREATE TABLE IF NOT EXISTS index_backups (
                endpoint_fp TEXT NOT NULL,
                schema_name TEXT NOT NULL,
                table_name TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (endpoint_fp, schema_name, table_name)
            );

            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                conn_id TEXT NOT NULL DEFAULT '',
                conn_name TEXT NOT NULL DEFAULT '',
                env_tag TEXT NOT NULL DEFAULT 'DEV',
                db_kind TEXT NOT NULL DEFAULT 'PG',
                action_type TEXT NOT NULL,
                target_object TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                detail_json TEXT NOT NULL DEFAULT '{}',
                error_msg TEXT NOT NULL DEFAULT ''
            );
            "#,
        )
        .map_err(|e| MigratorError::Storage(format!("初始化 SQLite 表结构失败: {e}")))?;

        // Seed default connections if empty
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM saved_connections;", [], |r| r.get(0))
            .unwrap_or(0);
        if count == 0 {
            let now = Self::now_iso();
            let defaults = [
                (
                    "default_source",
                    "源端 DWS 默认连接",
                    "DWS",
                    "DEV",
                    0,
                    "127.0.0.1",
                    8000,
                    "gaussdb",
                    "dbadmin",
                    "public",
                ),
                (
                    "default_target",
                    "目标 PG 默认连接",
                    "PG",
                    "DEV",
                    0,
                    "127.0.0.1",
                    5432,
                    "postgres",
                    "postgres",
                    "public",
                ),
            ];
            for (id, name, dtype, env, ro, host, port, db, usr, sch) in defaults {
                conn.execute(
                    r#"
                    INSERT OR IGNORE INTO saved_connections (
                        id, name, db_type, env_tag, readonly_lock, host, port, dbname, user,
                        password_enc, schema_name, options_json, updated_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, '', ?10, '{}', ?11);
                    "#,
                    params![id, name, dtype, env, ro, host, port, db, usr, sch, now],
                )
                .map_err(|e| MigratorError::Storage(format!("写入默认连接失败: {e}")))?;
            }
        }
        Ok(())
    }

    // =========================================================================
    // Multi-Connection CRUD
    // =========================================================================

    pub fn list_connections(&self) -> MigratorResult<Vec<ConnectionSummary>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let mut stmt = conn
            .prepare(
                r#"
                SELECT id, name, db_type, env_tag, readonly_lock, host, port, dbname, user,
                       password_enc, schema_name, options_json, updated_at
                FROM saved_connections
                ORDER BY
                    CASE WHEN id = 'default_source' THEN 0
                         WHEN id = 'default_target' THEN 1
                         ELSE 2 END,
                    name ASC;
                "#,
            )
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let rows = stmt
            .query_map([], |r| {
                let db_type_raw: String = r.get(2)?;
                let env_raw: String = r.get(3)?;
                let ro_int: i64 = r.get(4)?;
                let pwd_enc: String = r.get(9)?;
                let opts_raw: String = r.get(11)?;
                Ok(ConnectionSummary {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    db_type: DbKind::parse_loose(&db_type_raw),
                    env_tag: EnvTag::parse_loose(&env_raw),
                    readonly_lock: ro_int != 0,
                    host: r.get(5)?,
                    port: r.get::<_, i64>(6)? as u16,
                    dbname: r.get(7)?,
                    user: r.get(8)?,
                    schema: r.get(10)?,
                    has_password: !pwd_enc.is_empty(),
                    password: String::new(), // NEVER expose password
                    options: serde_json::from_str(&opts_raw).unwrap_or_else(|_| json!({})),
                    updated_at: r.get(12)?,
                })
            })
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let mut list = Vec::new();
        for item in rows {
            list.push(item.map_err(|e| MigratorError::Storage(e.to_string()))?);
        }
        Ok(list)
    }

    pub fn get_connection_resolved(
        &self,
        conn_id: &str,
    ) -> MigratorResult<Option<ResolvedConnectionConfig>> {
        if conn_id.trim().is_empty() {
            return Ok(None);
        }
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let row = conn
            .query_row(
                r#"
                SELECT id, name, db_type, env_tag, readonly_lock, host, port, dbname, user,
                       password_enc, schema_name, options_json
                FROM saved_connections WHERE id = ?1;
                "#,
                params![conn_id.trim()],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, String>(8)?,
                        r.get::<_, String>(9)?,
                        r.get::<_, String>(10)?,
                        r.get::<_, String>(11)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        match row {
            None => Ok(None),
            Some((
                id,
                name,
                db_type_raw,
                env_raw,
                ro,
                host,
                port,
                dbname,
                user,
                pwd_enc,
                schema,
                opts_raw,
            )) => {
                let raw_pwd = self.vault.decrypt(&pwd_enc)?;
                Ok(Some(ResolvedConnectionConfig {
                    id,
                    name,
                    db_type: DbKind::parse_loose(&db_type_raw),
                    env_tag: EnvTag::parse_loose(&env_raw),
                    readonly_lock: ro != 0,
                    host,
                    port: port as u16,
                    dbname,
                    user,
                    password: SecretString::from(raw_pwd),
                    schema: if schema.is_empty() {
                        "public".to_string()
                    } else {
                        schema
                    },
                    options: serde_json::from_str(&opts_raw).unwrap_or_else(|_| json!({})),
                }))
            }
        }
    }

    pub fn save_connection(
        &self,
        req: &SaveConnectionRequest,
    ) -> MigratorResult<ConnectionSummary> {
        let now = Self::now_iso();
        let cid = if req.id.trim().is_empty() {
            format!("conn_{}", &Uuid::new_v4().simple().to_string()[..8])
        } else {
            req.id.trim().to_string()
        };
        let db_type = DbKind::parse_loose(req.db_type.as_deref().unwrap_or("PG"));
        let env_tag = EnvTag::parse_loose(req.env_tag.as_deref().unwrap_or("DEV"));
        // Default PROD connections to readonly_lock = true unless explicitly specified
        let readonly_lock = req.readonly_lock.unwrap_or(env_tag == EnvTag::Prod);
        let host = if req.host.trim().is_empty() {
            "127.0.0.1".to_string()
        } else {
            req.host.trim().to_string()
        };
        let port = req.port.unwrap_or_else(|| db_type.default_port());
        let dbname = if req.dbname.trim().is_empty() {
            "postgres".to_string()
        } else {
            req.dbname.trim().to_string()
        };
        let user = req.user.trim().to_string();
        let schema = req
            .schema
            .as_deref()
            .or(req.schema_name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(if db_type.is_mysql_wire_family() {
                dbname.as_str()
            } else {
                "public"
            })
            .to_string();
        let name = if req.name.trim().is_empty() {
            format!("{} ({}:{}/{})", db_type.as_str(), host, port, dbname)
        } else {
            req.name.trim().to_string()
        };
        let options_json = serde_json::to_string(&req.options.clone().unwrap_or_else(|| json!({})))
            .unwrap_or_else(|_| "{}".to_string());

        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let existing_enc: Option<String> = conn
            .query_row(
                "SELECT password_enc FROM saved_connections WHERE id = ?1;",
                params![cid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let enc_pwd = if req.clear_password {
            String::new()
        } else if let Some(ref p) = req.password {
            if !p.is_empty() {
                self.vault.encrypt(p)?
            } else {
                existing_enc.unwrap_or_default()
            }
        } else {
            existing_enc.unwrap_or_default()
        };

        conn.execute(
            r#"
            INSERT INTO saved_connections (
                id, name, db_type, env_tag, readonly_lock, host, port, dbname, user,
                password_enc, schema_name, options_json, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                db_type = excluded.db_type,
                env_tag = excluded.env_tag,
                readonly_lock = excluded.readonly_lock,
                host = excluded.host,
                port = excluded.port,
                dbname = excluded.dbname,
                user = excluded.user,
                password_enc = excluded.password_enc,
                schema_name = excluded.schema_name,
                options_json = excluded.options_json,
                updated_at = excluded.updated_at;
            "#,
            params![
                cid,
                name,
                db_type.as_str(),
                env_tag.as_str(),
                if readonly_lock { 1 } else { 0 },
                host,
                port as i64,
                dbname,
                user,
                enc_pwd,
                schema,
                options_json,
                now
            ],
        )
        .map_err(|e| MigratorError::Storage(format!("保存连接失败: {e}")))?;

        Ok(ConnectionSummary {
            id: cid,
            name,
            db_type,
            env_tag,
            readonly_lock,
            host,
            port,
            dbname,
            user,
            schema,
            has_password: !enc_pwd.is_empty(),
            password: String::new(),
            options: req.options.clone().unwrap_or_else(|| json!({})),
            updated_at: now,
        })
    }

    pub fn delete_connection(&self, conn_id: &str) -> MigratorResult<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let changed = conn
            .execute(
                "DELETE FROM saved_connections WHERE id = ?1;",
                params![conn_id.trim()],
            )
            .map_err(|e| MigratorError::Storage(e.to_string()))?;
        Ok(changed > 0)
    }

    pub fn resolve_connection_ref(
        &self,
        cref: &ConnectionRef,
    ) -> MigratorResult<ResolvedConnectionConfig> {
        let cid = cref
            .conn_id
            .as_deref()
            .or(cref.id.as_deref())
            .map(str::trim)
            .unwrap_or("");
        let stored = if !cid.is_empty() {
            self.get_connection_resolved(cid)?
        } else {
            None
        };

        let inline_host = cref.host.as_deref().map(str::trim).unwrap_or("");
        if let Some(mut s) = stored.clone() {
            if inline_host.is_empty() && cref.dbname.as_deref().unwrap_or("").trim().is_empty() {
                if let Some(ref sch) = cref.schema {
                    if !sch.trim().is_empty() {
                        s.schema = sch.trim().to_string();
                    }
                }
                return Ok(s);
            }
        }

        let db_type = cref
            .db_type
            .as_deref()
            .map(DbKind::parse_loose)
            .or_else(|| stored.as_ref().map(|s| s.db_type))
            .unwrap_or(DbKind::Pg);
        let env_tag = cref
            .env_tag
            .as_deref()
            .map(EnvTag::parse_loose)
            .or_else(|| stored.as_ref().map(|s| s.env_tag))
            .unwrap_or(EnvTag::Dev);
        let readonly_lock = cref
            .readonly_lock
            .or_else(|| stored.as_ref().map(|s| s.readonly_lock))
            .unwrap_or(false);
        let host = if !inline_host.is_empty() {
            inline_host.to_string()
        } else {
            stored.as_ref().map(|s| s.host.clone()).unwrap_or_default()
        };
        let port = cref
            .port
            .or_else(|| stored.as_ref().map(|s| s.port))
            .unwrap_or_else(|| db_type.default_port());
        let dbname = cref
            .dbname
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| stored.as_ref().map(|s| s.dbname.clone()))
            .unwrap_or_default();
        let user = cref
            .user
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| stored.as_ref().map(|s| s.user.clone()))
            .unwrap_or_default();
        let schema = cref
            .schema
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| stored.as_ref().map(|s| s.schema.clone()))
            .unwrap_or_else(|| {
                if db_type.is_mysql_wire_family() {
                    dbname.clone()
                } else {
                    "public".to_string()
                }
            });
        let password = match cref.password.as_deref() {
            Some(p) if !p.is_empty() => SecretString::from(p.to_string()),
            _ => stored
                .as_ref()
                .map(|s| s.password.clone())
                .unwrap_or_else(|| SecretString::from(String::new())),
        };
        let name = cref
            .name
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(String::from)
            .or_else(|| stored.as_ref().map(|s| s.name.clone()))
            .unwrap_or_else(|| format!("{} ({}:{}/{})", db_type.as_str(), host, port, dbname));
        let options = cref
            .options
            .clone()
            .or_else(|| stored.as_ref().map(|s| s.options.clone()))
            .unwrap_or_else(|| json!({}));

        Ok(ResolvedConnectionConfig {
            id: cid.to_string(),
            name,
            db_type,
            env_tag,
            readonly_lock,
            host,
            port,
            dbname,
            user,
            password,
            schema,
            options,
        })
    }

    // =========================================================================
    // UI Session KV Store (Password Stripped)
    // =========================================================================

    pub fn save_ui_session(&self, mut session: Value) -> MigratorResult<()> {
        if let Some(obj) = session.as_object_mut() {
            for key in ["SOURCE", "TARGET", "source_conn", "target_conn"] {
                if let Some(sub) = obj.get_mut(key).and_then(Value::as_object_mut) {
                    if sub.contains_key("password") {
                        sub.insert("password".to_string(), Value::String(String::new()));
                    }
                }
            }
        }
        let payload = serde_json::to_string_pretty(&session)?;
        let now = Self::now_iso();
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        conn.execute(
            r#"
            INSERT INTO app_kv_settings (setting_key, setting_json, updated_at)
            VALUES ('LAST_UI_SESSION', ?1, ?2)
            ON CONFLICT(setting_key) DO UPDATE SET
                setting_json = excluded.setting_json,
                updated_at = excluded.updated_at;
            "#,
            params![payload, now],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let _ = fs::write(self.app_dir.join("last_session_config.json"), &payload);
        Ok(())
    }

    pub fn load_ui_session(&self) -> MigratorResult<Value> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT setting_json FROM app_kv_settings WHERE setting_key = 'LAST_UI_SESSION';",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| MigratorError::Storage(e.to_string()))?;
        if let Some(text) = raw {
            if let Ok(v) = serde_json::from_str::<Value>(&text) {
                return Ok(v);
            }
        }
        Ok(json!({}))
    }

    // =========================================================================
    // Job & Shard Checkpointing (Endpoint-Aware SHA-256 Signature)
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub fn compute_job_signature(
        job_type: &str,
        src_endpoint_fp: &str,
        source_schema: &str,
        source_table: &str,
        tgt_endpoint_fp: &str,
        target_schema: &str,
        target_table: &str,
        local_dir: &str,
        shard_mode: &str,
        where_clauses: &[String],
        column_mappings: Option<&[ColumnMappingSpec]>,
    ) -> String {
        let mut hasher = Sha256::new();
        hasher.update(src_endpoint_fp.as_bytes());
        hasher.update([0x02]);
        hasher.update(tgt_endpoint_fp.as_bytes());
        hasher.update([0x02]);
        for wc in where_clauses {
            hasher.update(wc.trim().as_bytes());
            hasher.update([0x00]);
        }
        if let Some(cols) = column_mappings {
            for m in cols {
                hasher.update(
                    format!("{}->{}::{:?}", m.source_col, m.target_col, m.transform).as_bytes(),
                );
                hasher.update([0x01]);
            }
        }
        let digest = hex::encode(hasher.finalize());
        let digest_short = &digest[..12];
        format!(
            "{job_type}::{source_schema}.{source_table}->{target_schema}.{target_table}::{local_dir}::{shard_mode}::{}::{digest_short}",
            where_clauses.len()
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_or_create_job(
        &self,
        job_type: &str,
        src_endpoint_fp: &str,
        source_schema: &str,
        source_table: &str,
        tgt_endpoint_fp: &str,
        target_schema: &str,
        target_table: &str,
        local_dir: &str,
        shard_mode: &str,
        where_clauses: &[String],
        force_new: bool,
        column_mappings: Option<&[ColumnMappingSpec]>,
    ) -> MigratorResult<(String, Vec<ShardRecord>, bool)> {
        let now = Self::now_iso();
        let job_id = Self::compute_job_signature(
            job_type,
            src_endpoint_fp,
            source_schema,
            source_table,
            tgt_endpoint_fp,
            target_schema,
            target_table,
            local_dir,
            shard_mode,
            where_clauses,
            column_mappings,
        );

        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;

        if !force_new {
            let exists: Option<String> = conn
                .query_row(
                    "SELECT job_id FROM migration_jobs WHERE job_id = ?1;",
                    params![job_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| MigratorError::Storage(e.to_string()))?;

            if exists.is_some() {
                conn.execute(
                    r#"
                    UPDATE migration_shards
                    SET status = 'FAILED', error_msg = 'Interrupted in previous run', updated_at = ?1
                    WHERE job_id = ?2 AND status = 'RUNNING';
                    "#,
                    params![now, job_id],
                )
                .map_err(|e| MigratorError::Storage(e.to_string()))?;

                let shards = Self::query_shards_locked(&conn, &job_id)?;
                if shards.len() == where_clauses.len() {
                    return Ok((job_id, shards, true));
                }
            }
        }

        conn.execute(
            "DELETE FROM migration_shards WHERE job_id = ?1;",
            params![job_id],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;
        conn.execute(
            "DELETE FROM migration_jobs WHERE job_id = ?1;",
            params![job_id],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;

        conn.execute(
            r#"
            INSERT INTO migration_jobs (
                job_id, job_type, source_schema, source_table, target_schema, target_table,
                local_dir, shard_mode, total_shards, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11);
            "#,
            params![
                job_id,
                job_type,
                source_schema,
                source_table,
                target_schema,
                target_table,
                local_dir,
                shard_mode,
                where_clauses.len() as i64,
                now,
                now
            ],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let mut shards = Vec::with_capacity(where_clauses.len());
        for (i, wc) in where_clauses.iter().enumerate() {
            let sid = (i + 1) as u32;
            conn.execute(
                r#"
                INSERT INTO migration_shards (job_id, shard_id, where_clause, status, updated_at)
                VALUES (?1, ?2, ?3, 'PENDING', ?4);
                "#,
                params![job_id, sid as i64, wc, now],
            )
            .map_err(|e| MigratorError::Storage(e.to_string()))?;
            shards.push(ShardRecord {
                shard_id: sid,
                where_clause: wc.clone(),
                status: "PENDING".to_string(),
                rows_transferred: 0,
                bytes_transferred: 0,
                duration_sec: 0.0,
                error_msg: String::new(),
                file_path: String::new(),
            });
        }

        Ok((job_id, shards, false))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_shard_status(
        &self,
        job_id: &str,
        shard_id: u32,
        status: &str,
        rows_transferred: u64,
        bytes_transferred: u64,
        duration_sec: f64,
        error_msg: &str,
        file_path: &str,
    ) -> MigratorResult<()> {
        let now = Self::now_iso();
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let rounded = (duration_sec * 1000.0).round() / 1000.0;
        conn.execute(
            r#"
            UPDATE migration_shards
            SET status = ?1,
                rows_transferred = ?2,
                bytes_transferred = ?3,
                duration_sec = ?4,
                error_msg = ?5,
                file_path = COALESCE(NULLIF(?6, ''), file_path),
                updated_at = ?7
            WHERE job_id = ?8 AND shard_id = ?9;
            "#,
            params![
                status,
                rows_transferred as i64,
                bytes_transferred as i64,
                rounded,
                error_msg,
                file_path,
                now,
                job_id,
                shard_id as i64
            ],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;
        conn.execute(
            "UPDATE migration_jobs SET updated_at = ?1 WHERE job_id = ?2;",
            params![now, job_id],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;
        Ok(())
    }

    pub fn get_job_shards(&self, job_id: &str) -> MigratorResult<Vec<ShardRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        Self::query_shards_locked(&conn, job_id)
    }

    pub fn get_latest_job_shards(&self) -> MigratorResult<(Option<JobRecord>, Vec<ShardRecord>)> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let job: Option<JobRecord> = conn
            .query_row(
                r#"
                SELECT job_id, job_type, source_schema, source_table, target_schema, target_table,
                       local_dir, shard_mode, total_shards, created_at, updated_at
                FROM migration_jobs
                ORDER BY updated_at DESC
                LIMIT 1;
                "#,
                [],
                |r| {
                    Ok(JobRecord {
                        job_id: r.get(0)?,
                        job_type: r.get(1)?,
                        source_schema: r.get(2)?,
                        source_table: r.get(3)?,
                        target_schema: r.get(4)?,
                        target_table: r.get(5)?,
                        local_dir: r.get(6)?,
                        shard_mode: r.get(7)?,
                        total_shards: r.get::<_, i64>(8)? as u32,
                        created_at: r.get(9)?,
                        updated_at: r.get(10)?,
                    })
                },
            )
            .optional()
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        match job {
            None => Ok((None, Vec::new())),
            Some(j) => {
                let shards = Self::query_shards_locked(&conn, &j.job_id)?;
                Ok((Some(j), shards))
            }
        }
    }

    fn query_shards_locked(conn: &Connection, job_id: &str) -> MigratorResult<Vec<ShardRecord>> {
        let mut stmt = conn
            .prepare(
                r#"
                SELECT shard_id, where_clause, status, rows_transferred,
                       bytes_transferred, duration_sec, error_msg, file_path
                FROM migration_shards
                WHERE job_id = ?1
                ORDER BY shard_id ASC;
                "#,
            )
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let rows = stmt
            .query_map(params![job_id], |r| {
                Ok(ShardRecord {
                    shard_id: r.get::<_, i64>(0)? as u32,
                    where_clause: r.get(1)?,
                    status: r.get(2)?,
                    rows_transferred: r.get::<_, i64>(3)? as u64,
                    bytes_transferred: r.get::<_, i64>(4)? as u64,
                    duration_sec: r.get(5)?,
                    error_msg: r.get(6)?,
                    file_path: r.get(7)?,
                })
            })
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let mut out = Vec::new();
        for item in rows {
            out.push(item.map_err(|e| MigratorError::Storage(e.to_string()))?);
        }
        Ok(out)
    }

    // =========================================================================
    // Merge-Union Index Backups (SQLite + Durable JSON Export)
    // =========================================================================

    pub fn index_backup_json_path(&self, schema: &str, table: &str) -> PathBuf {
        let safe = |s: &str| -> String {
            s.chars()
                .map(|c| {
                    if c.is_alphanumeric() || c == '_' || c == '-' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect()
        };
        self.app_dir.join(format!(
            "index_backup_{}_{}.json",
            safe(schema),
            safe(table)
        ))
    }

    /// Merge-Union incoming index/constraint definitions with any prior backup so partial drops
    /// NEVER overwrite previously saved index definitions!
    pub fn merge_and_save_index_backup(
        &self,
        endpoint_fp: &str,
        current: &IndexBackupPayload,
    ) -> MigratorResult<IndexBackupPayload> {
        let existing = self.load_index_backup(endpoint_fp, &current.schema, &current.table)?;
        let mut constraints_map = BTreeMap::new();
        let mut indexes_map = BTreeMap::new();

        if let Some(old) = existing {
            for c in old.constraints {
                constraints_map.insert(c.name.clone(), c);
            }
            for i in old.indexes {
                indexes_map.insert(i.name.clone(), i);
            }
        }
        for c in &current.constraints {
            constraints_map.insert(c.name.clone(), c.clone());
        }
        for i in &current.indexes {
            indexes_map.insert(i.name.clone(), i.clone());
        }

        let merged = IndexBackupPayload {
            schema: current.schema.clone(),
            table: current.table.clone(),
            backed_up_at: Self::now_iso(),
            constraints: constraints_map.into_values().collect(),
            indexes: indexes_map.into_values().collect(),
        };

        if merged.constraints.is_empty() && merged.indexes.is_empty() {
            return Ok(merged);
        }

        let payload_json = serde_json::to_string_pretty(&merged)?;
        let now = Self::now_iso();
        {
            let conn = self
                .conn
                .lock()
                .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
            conn.execute(
                r#"
                INSERT INTO index_backups (endpoint_fp, schema_name, table_name, payload_json, updated_at)
                VALUES (?1, ?2, ?3, ?4, ?5)
                ON CONFLICT(endpoint_fp, schema_name, table_name) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    updated_at = excluded.updated_at;
                "#,
                params![endpoint_fp, merged.schema, merged.table, payload_json, now],
            )
            .map_err(|e| MigratorError::Storage(e.to_string()))?;
        }

        // Also flush durable JSON file mirror with sync_all()
        let json_path = self.index_backup_json_path(&merged.schema, &merged.table);
        let mut file = fs::File::create(&json_path)?;
        use std::io::Write;
        file.write_all(payload_json.as_bytes())?;
        file.sync_all()?;

        Ok(merged)
    }

    pub fn load_index_backup(
        &self,
        endpoint_fp: &str,
        schema: &str,
        table: &str,
    ) -> MigratorResult<Option<IndexBackupPayload>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT payload_json FROM index_backups WHERE endpoint_fp = ?1 AND schema_name = ?2 AND table_name = ?3;",
                params![endpoint_fp, schema, table],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        if let Some(json_str) = raw {
            return Ok(Some(serde_json::from_str(&json_str)?));
        }

        // Fallback to local JSON file mirror if present
        let path = self.index_backup_json_path(schema, table);
        if path.is_file() {
            let text = fs::read_to_string(&path)?;
            return Ok(Some(serde_json::from_str(&text)?));
        }
        Ok(None)
    }

    // =========================================================================
    // Enterprise Audit Log Trail
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub fn record_audit_log(
        &self,
        conn_id: &str,
        conn_name: &str,
        env_tag: EnvTag,
        db_kind: DbKind,
        action_type: &str,
        target_object: &str,
        status: &str,
        duration_ms: u64,
        detail: Value,
        error_msg: &str,
    ) -> MigratorResult<()> {
        let now = Self::now_iso();
        let detail_json = serde_json::to_string(&detail).unwrap_or_else(|_| "{}".to_string());
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        conn.execute(
            r#"
            INSERT INTO audit_logs (
                timestamp, conn_id, conn_name, env_tag, db_kind, action_type,
                target_object, status, duration_ms, detail_json, error_msg
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11);
            "#,
            params![
                now,
                conn_id,
                conn_name,
                env_tag.as_str(),
                db_kind.as_str(),
                action_type,
                target_object,
                status,
                duration_ms as i64,
                detail_json,
                error_msg
            ],
        )
        .map_err(|e| MigratorError::Storage(e.to_string()))?;
        Ok(())
    }

    pub fn list_audit_logs(&self, limit: usize) -> MigratorResult<Vec<AuditLogRecord>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| MigratorError::Storage("状态库锁已中毒".into()))?;
        let mut stmt = conn
            .prepare(
                r#"
                SELECT id, timestamp, conn_id, conn_name, env_tag, db_kind, action_type,
                       target_object, status, duration_ms, detail_json, error_msg
                FROM audit_logs
                ORDER BY id DESC
                LIMIT ?1;
                "#,
            )
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let rows = stmt
            .query_map(params![limit as i64], |r| {
                let env_s: String = r.get(4)?;
                let kind_s: String = r.get(5)?;
                Ok(AuditLogRecord {
                    id: r.get(0)?,
                    timestamp: r.get(1)?,
                    conn_id: r.get(2)?,
                    conn_name: r.get(3)?,
                    env_tag: EnvTag::parse_loose(&env_s),
                    db_kind: DbKind::parse_loose(&kind_s),
                    action_type: r.get(6)?,
                    target_object: r.get(7)?,
                    status: r.get(8)?,
                    duration_ms: r.get::<_, i64>(9)? as u64,
                    detail_json: r.get(10)?,
                    error_msg: r.get(11)?,
                })
            })
            .map_err(|e| MigratorError::Storage(e.to_string()))?;

        let mut list = Vec::new();
        for item in rows {
            list.push(item.map_err(|e| MigratorError::Storage(e.to_string()))?);
        }
        Ok(list)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_model::{ConstraintMetadata, IndexMetadata};
    use tempfile::TempDir;

    #[test]
    fn test_connection_crud_encrypts_password_and_preserves_env_lock() {
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(dir.path().join("state.db")).unwrap();

        let saved = store
            .save_connection(&SaveConnectionRequest {
                name: "核心生产库".into(),
                db_type: Some("DWS".into()),
                env_tag: Some("PROD".into()),
                readonly_lock: None, // defaults true for PROD
                host: "10.10.1.5".into(),
                port: Some(8000),
                dbname: "core_bank".into(),
                user: "etl_ro".into(),
                password: Some("BankSecret#99".into()),
                ..Default::default()
            })
            .unwrap();

        assert_eq!(saved.env_tag, EnvTag::Prod);
        assert!(saved.readonly_lock);
        assert!(saved.has_password);
        assert!(saved.password.is_empty());

        let resolved = store.get_connection_resolved(&saved.id).unwrap().unwrap();
        assert_eq!(resolved.password_plaintext(), "BankSecret#99");
        assert!(format!("{resolved:?}").contains("[REDACTED]"));
        assert!(!format!("{resolved:?}").contains("BankSecret#99"));

        // Updating without password preserves encrypted secret
        let updated = store
            .save_connection(&SaveConnectionRequest {
                id: saved.id.clone(),
                name: "核心生产库-只读".into(),
                db_type: Some("DWS".into()),
                env_tag: Some("PROD".into()),
                readonly_lock: Some(true),
                host: "10.10.1.5".into(),
                port: Some(8000),
                dbname: "core_bank".into(),
                user: "etl_ro".into(),
                password: Some(String::new()),
                ..Default::default()
            })
            .unwrap();
        assert!(updated.has_password);
        let resolved2 = store.get_connection_resolved(&saved.id).unwrap().unwrap();
        assert_eq!(resolved2.password_plaintext(), "BankSecret#99");
    }

    #[test]
    fn test_job_signature_prevents_cross_cluster_collision_and_resumes_running() {
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(dir.path().join("state.db")).unwrap();
        let clauses = vec![
            "id >= 1 AND id < 100".into(),
            "id >= 100 AND id < 200".into(),
        ];

        let sig_a = StateStore::compute_job_signature(
            "DB_SYNC",
            "pg://cluster-a:5432/db",
            "public",
            "orders",
            "pg://target:5432/db",
            "public",
            "orders",
            "",
            "NUMERIC",
            &clauses,
            None,
        );
        let sig_b = StateStore::compute_job_signature(
            "DB_SYNC",
            "pg://cluster-b:5432/db",
            "public",
            "orders",
            "pg://target:5432/db",
            "public",
            "orders",
            "",
            "NUMERIC",
            &clauses,
            None,
        );
        assert_ne!(sig_a, sig_b);

        let (jid, shards, resumed) = store
            .find_or_create_job(
                "DB_SYNC",
                "pg://cluster-a:5432/db",
                "public",
                "orders",
                "pg://target:5432/db",
                "public",
                "orders",
                "",
                "NUMERIC",
                &clauses,
                false,
                None,
            )
            .unwrap();
        assert!(!resumed);
        assert_eq!(shards.len(), 2);

        store
            .update_shard_status(&jid, 1, "SUCCESS", 100, 4096, 0.5, "", "")
            .unwrap();
        store
            .update_shard_status(&jid, 2, "RUNNING", 0, 0, 0.0, "", "")
            .unwrap();

        // Simulate crash recovery on next start
        let (_jid2, shards2, resumed2) = store
            .find_or_create_job(
                "DB_SYNC",
                "pg://cluster-a:5432/db",
                "public",
                "orders",
                "pg://target:5432/db",
                "public",
                "orders",
                "",
                "NUMERIC",
                &clauses,
                false,
                None,
            )
            .unwrap();
        assert!(resumed2);
        assert_eq!(shards2[0].status, "SUCCESS");
        assert_eq!(shards2[1].status, "FAILED");
        assert_eq!(shards2[1].error_msg, "Interrupted in previous run");
    }

    #[test]
    fn test_index_backup_merge_union_never_loses_prior_definitions() {
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(dir.path().join("state.db")).unwrap();
        let fp = "pg://127.0.0.1:5432/bank";

        let first = IndexBackupPayload {
            schema: "public".into(),
            table: "txns".into(),
            backed_up_at: "2026-01-01T00:00:00".into(),
            constraints: vec![ConstraintMetadata {
                name: "txns_pkey".into(),
                constraint_type: "p".into(),
                definition: "PRIMARY KEY (id)".into(),
                drop_ddl:
                    "ALTER TABLE \"public\".\"txns\" DROP CONSTRAINT IF EXISTS \"txns_pkey\";"
                        .into(),
                rebuild_ddl:
                    "ALTER TABLE \"public\".\"txns\" ADD CONSTRAINT \"txns_pkey\" PRIMARY KEY (id);"
                        .into(),
            }],
            indexes: vec![IndexMetadata {
                name: "idx_txns_dt".into(),
                indexdef: "CREATE INDEX idx_txns_dt ON public.txns (dt);".into(),
                drop_ddl: "DROP INDEX IF EXISTS \"public\".\"idx_txns_dt\";".into(),
                rebuild_ddl: "CREATE INDEX idx_txns_dt ON public.txns (dt);".into(),
            }],
        };
        store.merge_and_save_index_backup(fp, &first).unwrap();

        // Simulate partial drop retry where `idx_txns_dt` was already dropped and only a new index remains
        let second = IndexBackupPayload {
            schema: "public".into(),
            table: "txns".into(),
            backed_up_at: "2026-01-01T00:05:00".into(),
            constraints: vec![],
            indexes: vec![IndexMetadata {
                name: "idx_txns_acct".into(),
                indexdef: "CREATE INDEX idx_txns_acct ON public.txns (acct_no);".into(),
                drop_ddl: "DROP INDEX IF EXISTS \"public\".\"idx_txns_acct\";".into(),
                rebuild_ddl: "CREATE INDEX idx_txns_acct ON public.txns (acct_no);".into(),
            }],
        };
        let merged = store.merge_and_save_index_backup(fp, &second).unwrap();
        assert_eq!(merged.constraints.len(), 1);
        assert_eq!(merged.indexes.len(), 2);
    }

    #[test]
    fn test_audit_log_recording() {
        let dir = TempDir::new().unwrap();
        let store = StateStore::open(dir.path().join("state.db")).unwrap();
        store
            .record_audit_log(
                "conn_1",
                "PROD-DWS",
                EnvTag::Prod,
                DbKind::Dws,
                "PRE_TRUNCATE",
                "public.txns",
                "BLOCKED",
                1,
                json!({"reason": "readonly_lock"}),
                "blocked",
            )
            .unwrap();
        let logs = store.list_audit_logs(10).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].action_type, "PRE_TRUNCATE");
        assert_eq!(logs[0].env_tag, EnvTag::Prod);
    }
}
