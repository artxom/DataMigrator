use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Supported database & endpoint kinds (extensible for heterogeneous engines).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DbKind {
    Dws,
    #[serde(alias = "POSTGRES", alias = "POSTGRESQL")]
    Pg,
    Mysql,
    Mariadb,
    Tidb,
    OceanbaseMysql,
    OceanbaseOracle,
    Oracle,
    Dm8,
    Kingbase,
    Mssql,
    Clickhouse,
    Sqlite,
    LocalFile,
}

impl DbKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Dws => "DWS",
            Self::Pg => "PG",
            Self::Mysql => "MYSQL",
            Self::Mariadb => "MARIADB",
            Self::Tidb => "TIDB",
            Self::OceanbaseMysql => "OCEANBASE_MYSQL",
            Self::OceanbaseOracle => "OCEANBASE_ORACLE",
            Self::Oracle => "ORACLE",
            Self::Dm8 => "DM8",
            Self::Kingbase => "KINGBASE",
            Self::Mssql => "MSSQL",
            Self::Clickhouse => "CLICKHOUSE",
            Self::Sqlite => "SQLITE",
            Self::LocalFile => "LOCAL_FILE",
        }
    }

    pub fn parse_loose(raw: &str) -> Self {
        match raw.trim().to_uppercase().as_str() {
            "DWS" | "GAUSSDB" | "OPENGAUSS" => Self::Dws,
            "PG" | "POSTGRES" | "POSTGRESQL" => Self::Pg,
            "MYSQL" => Self::Mysql,
            "MARIADB" => Self::Mariadb,
            "TIDB" => Self::Tidb,
            "OCEANBASE_MYSQL" | "OB_MYSQL" => Self::OceanbaseMysql,
            "OCEANBASE_ORACLE" | "OB_ORACLE" => Self::OceanbaseOracle,
            "ORACLE" => Self::Oracle,
            "DM8" | "DAMENG" => Self::Dm8,
            "KINGBASE" | "KINGBASEES" => Self::Kingbase,
            "MSSQL" | "SQLSERVER" | "SQL_SERVER" => Self::Mssql,
            "CLICKHOUSE" | "CH" => Self::Clickhouse,
            "SQLITE" | "SQLITE3" => Self::Sqlite,
            "LOCAL" | "LOCAL_FILE" | "FILE" => Self::LocalFile,
            _ => Self::Pg,
        }
    }

    pub fn default_port(&self) -> u16 {
        match self {
            Self::Dws => 8000,
            Self::Pg => 5432,
            Self::Mysql | Self::Mariadb => 3306,
            Self::Tidb => 4000,
            Self::OceanbaseMysql | Self::OceanbaseOracle => 2881,
            Self::Oracle => 1521,
            Self::Dm8 => 5236,
            Self::Kingbase => 54321,
            Self::Mssql => 1433,
            Self::Clickhouse => 8123,
            Self::Sqlite | Self::LocalFile => 0,
        }
    }

    pub fn is_pg_wire_family(&self) -> bool {
        matches!(self, Self::Pg | Self::Dws | Self::Kingbase)
    }

    pub fn is_mysql_wire_family(&self) -> bool {
        matches!(
            self,
            Self::Mysql | Self::Mariadb | Self::Tidb | Self::OceanbaseMysql
        )
    }
}

/// Environment classification for enterprise banking safety guardrails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EnvTag {
    Prod,
    Uat,
    #[default]
    Dev,
}

impl EnvTag {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Prod => "PROD",
            Self::Uat => "UAT",
            Self::Dev => "DEV",
        }
    }

    pub fn parse_loose(raw: &str) -> Self {
        match raw.trim().to_uppercase().as_str() {
            "PROD" | "PRODUCTION" => Self::Prod,
            "UAT" | "STAGING" | "PRE" => Self::Uat,
            _ => Self::Dev,
        }
    }
}

/// Sanitized connection DTO returned to UI/API (NEVER contains plaintext password).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionSummary {
    pub id: String,
    pub name: String,
    pub db_type: DbKind,
    pub env_tag: EnvTag,
    pub readonly_lock: bool,
    pub host: String,
    pub port: u16,
    pub dbname: String,
    pub user: String,
    pub schema: String,
    pub has_password: bool,
    /// Always empty string in API responses for backward compatibility with v5 frontend.
    pub password: String,
    #[serde(default)]
    pub options: Value,
    pub updated_at: String,
}

/// Input payload for creating/updating a saved connection.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SaveConnectionRequest {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub db_type: Option<String>,
    #[serde(default)]
    pub env_tag: Option<String>,
    #[serde(default)]
    pub readonly_lock: Option<bool>,
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub dbname: String,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub clear_password: bool,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub schema_name: Option<String>,
    #[serde(default)]
    pub options: Option<Value>,
}

/// Runtime connection reference passed by API requests (either saved `conn_id` or inline fields).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ConnectionRef {
    #[serde(default)]
    pub conn_id: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub db_type: Option<String>,
    #[serde(default)]
    pub env_tag: Option<String>,
    #[serde(default)]
    pub readonly_lock: Option<bool>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub dbname: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub options: Option<Value>,
}

/// Fully resolved runtime connection config holding secret password in `SecretString`.
#[derive(Clone)]
pub struct ResolvedConnectionConfig {
    pub id: String,
    pub name: String,
    pub db_type: DbKind,
    pub env_tag: EnvTag,
    pub readonly_lock: bool,
    pub host: String,
    pub port: u16,
    pub dbname: String,
    pub user: String,
    pub password: SecretString,
    pub schema: String,
    pub options: Value,
}

impl std::fmt::Debug for ResolvedConnectionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedConnectionConfig")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("db_type", &self.db_type)
            .field("env_tag", &self.env_tag)
            .field("readonly_lock", &self.readonly_lock)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("dbname", &self.dbname)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("schema", &self.schema)
            .finish()
    }
}

impl ResolvedConnectionConfig {
    pub fn password_plaintext(&self) -> &str {
        self.password.expose_secret()
    }

    /// Deterministic endpoint fingerprint used in JobSignature and IndexBackup keys.
    pub fn endpoint_fingerprint(&self) -> String {
        format!(
            "{}://{}:{}/{}",
            self.db_type.as_str().to_lowercase(),
            self.host.trim().to_lowercase(),
            self.port,
            self.dbname.trim()
        )
    }

    pub fn display_label(&self) -> String {
        if self.db_type == DbKind::Sqlite || self.db_type == DbKind::LocalFile {
            format!("{} ({})", self.db_type.as_str(), self.dbname)
        } else {
            format!(
                "{} ({}:{}/{})",
                self.db_type.as_str(),
                self.host,
                self.port,
                self.dbname
            )
        }
    }

    /// True if both configs point to the exact same physical database instance & catalog.
    pub fn is_same_instance(&self, other: &Self) -> bool {
        if self.db_type != other.db_type {
            return false;
        }
        if self.db_type == DbKind::Sqlite {
            return self.dbname.trim() == other.dbname.trim();
        }
        self.host.trim().eq_ignore_ascii_case(other.host.trim())
            && self.port == other.port
            && self.dbname.trim() == other.dbname.trim()
    }
}
