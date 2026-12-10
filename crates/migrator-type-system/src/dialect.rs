use crate::map_type_to_target;
use chrono::NaiveDateTime;
use migrator_model::DbKind;
use migrator_spi::{SqlDialect, TargetTableDdlSpec};

pub const PG_DWS_HIDDEN_COLUMNS: &[&str] = &[
    "ctid",
    "xmin",
    "xmax",
    "cmin",
    "cmax",
    "tableoid",
    "xc_node_id",
    "gs_tuple_id",
    "tid",
    "rowid",
];

/// Dialect-aware SQL syntax helper covering all supported & extensible database families.
#[derive(Debug, Clone, Copy)]
pub struct GenericSqlDialect {
    kind: DbKind,
}

impl GenericSqlDialect {
    pub const fn new(kind: DbKind) -> Self {
        Self { kind }
    }
}

impl SqlDialect for GenericSqlDialect {
    fn db_kind(&self) -> DbKind {
        self.kind
    }

    fn quote_ident(&self, ident: &str) -> String {
        let raw = ident.trim();
        match self.kind {
            DbKind::Mysql
            | DbKind::Mariadb
            | DbKind::Tidb
            | DbKind::OceanbaseMysql
            | DbKind::Clickhouse => {
                let escaped = raw.replace('`', "``");
                format!("`{escaped}`")
            }
            DbKind::Mssql => {
                let escaped = raw.replace(']', "]]");
                format!("[{escaped}]")
            }
            _ => {
                // Standard SQL double-quote escaping (`"` -> `""`) for PG, DWS, Oracle, DM8, Kingbase, SQLite
                let escaped = raw.replace('"', "\"\"");
                format!("\"{escaped}\"")
            }
        }
    }

    fn qualify_table(&self, schema: &str, table: &str) -> String {
        if self.kind == DbKind::Sqlite || schema.trim().is_empty() {
            self.quote_ident(table)
        } else {
            format!("{}.{}", self.quote_ident(schema), self.quote_ident(table))
        }
    }

    fn hidden_system_columns(&self) -> &'static [&'static str] {
        if self.kind.is_pg_wire_family() {
            PG_DWS_HIDDEN_COLUMNS
        } else {
            &[]
        }
    }

    fn hash_mod_predicate(&self, col_quoted: &str, num_shards: u32, remainder: u32) -> String {
        match self.kind {
            DbKind::Pg | DbKind::Dws | DbKind::Kingbase => {
                format!(
                    "MOD(ABS(hashtext({col_quoted}::text)::bigint), {num_shards}) = {remainder}"
                )
            }
            DbKind::Mysql | DbKind::Mariadb | DbKind::Tidb | DbKind::OceanbaseMysql => {
                format!("MOD(CRC32(CAST({col_quoted} AS CHAR)), {num_shards}) = {remainder}")
            }
            DbKind::Oracle | DbKind::OceanbaseOracle | DbKind::Dm8 => {
                let max_bucket = num_shards.saturating_sub(1);
                format!("ORA_HASH(TO_CHAR({col_quoted}), {max_bucket}) = {remainder}")
            }
            DbKind::Mssql => {
                format!("ABS(CAST(CHECKSUM({col_quoted}) AS BIGINT)) % {num_shards} = {remainder}")
            }
            DbKind::Clickhouse => {
                format!("modulo(cityHash64(toString({col_quoted})), {num_shards}) = {remainder}")
            }
            DbKind::Sqlite | DbKind::LocalFile => {
                // SQLite has no built-in hash function; use deterministic unicode+length integer mixing fallback
                // or direct integer modulo when numeric, ensuring non-overlapping deterministic buckets.
                format!(
                    "ABS((COALESCE(CAST({col_quoted} AS INTEGER), 0) * 31 + COALESCE(UNICODE(CAST({col_quoted} AS TEXT)), 0) + LENGTH(CAST({col_quoted} AS TEXT)))) % {num_shards} = {remainder}"
                )
            }
        }
    }

    fn time_range_predicate(
        &self,
        col_quoted: &str,
        start: &NaiveDateTime,
        end: &NaiveDateTime,
    ) -> String {
        let s = start.format("%Y-%m-%d %H:%M:%S");
        let e = end.format("%Y-%m-%d %H:%M:%S");
        match self.kind {
            DbKind::Oracle | DbKind::OceanbaseOracle | DbKind::Dm8 => format!(
                "{col_quoted} >= TO_TIMESTAMP('{s}', 'YYYY-MM-DD HH24:MI:SS') AND {col_quoted} < TO_TIMESTAMP('{e}', 'YYYY-MM-DD HH24:MI:SS')"
            ),
            _ => format!("{col_quoted} >= '{s}' AND {col_quoted} < '{e}'"),
        }
    }

    fn generate_create_table_ddl(&self, spec: &TargetTableDdlSpec) -> Vec<String> {
        let mut stmts = Vec::new();
        let qualified = self.qualify_table(&spec.schema, &spec.table);

        let col_defs: Vec<String> = spec
            .columns
            .iter()
            .map(|c| {
                let col_q = self.quote_ident(&c.column_name);
                let sql_type = if let Some(ref ct) = c.canonical_type {
                    crate::render_canonical_for_dialect(ct, self.kind).0
                } else {
                    map_type_to_target(self.kind, &c.data_type, self.kind).target_sql_type
                };
                if self.kind == DbKind::Clickhouse && !c.not_null {
                    format!("    {col_q} Nullable({sql_type})")
                } else {
                    let null_sql = if c.not_null { " NOT NULL" } else { "" };
                    format!("    {col_q} {sql_type}{null_sql}")
                }
            })
            .collect();

        match self.kind {
            DbKind::Dws => {
                let mut suffix = String::new();
                if let Some(ref orient) = spec.orientation {
                    let o = orient.trim().to_uppercase();
                    if o == "COLUMN" || o == "ROW" {
                        suffix.push_str(&format!("\nWITH (ORIENTATION = {o})"));
                    }
                }
                if !spec.columns.is_empty() {
                    let dk = spec
                        .dist_key_hint
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .and_then(|hint| {
                            spec.columns
                                .iter()
                                .find(|c| c.column_name.eq_ignore_ascii_case(hint.trim()))
                                .map(|c| c.column_name.as_str())
                        })
                        .unwrap_or(&spec.columns[0].column_name);
                    suffix.push_str(&format!("\nDISTRIBUTE BY HASH ({})", self.quote_ident(dk)));
                }
                stmts.push(format!(
                    "CREATE TABLE IF NOT EXISTS {qualified} (\n{}\n){suffix};",
                    col_defs.join(",\n")
                ));
            }
            DbKind::Mysql | DbKind::Mariadb | DbKind::Tidb | DbKind::OceanbaseMysql => {
                stmts.push(format!(
                    "CREATE TABLE IF NOT EXISTS {qualified} (\n{}\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;",
                    col_defs.join(",\n")
                ));
            }
            DbKind::Clickhouse => {
                let order_col = spec
                    .pk_columns
                    .first()
                    .map(String::as_str)
                    .or_else(|| spec.columns.first().map(|c| c.column_name.as_str()))
                    .unwrap_or("tuple()");
                let order_expr = if order_col == "tuple()" {
                    "tuple()".to_string()
                } else {
                    self.quote_ident(order_col)
                };
                stmts.push(format!(
                    "CREATE TABLE IF NOT EXISTS {qualified} (\n{}\n) ENGINE = MergeTree() ORDER BY ({order_expr});",
                    col_defs.join(",\n")
                ));
            }
            DbKind::Oracle | DbKind::OceanbaseOracle | DbKind::Dm8 => {
                stmts.push(format!(
                    "CREATE TABLE {qualified} (\n{}\n);",
                    col_defs.join(",\n")
                ));
            }
            DbKind::Mssql => {
                stmts.push(format!(
                    "IF OBJECT_ID(N'{qualified}', N'U') IS NULL\nCREATE TABLE {qualified} (\n{}\n);",
                    col_defs.join(",\n")
                ));
            }
            _ => {
                stmts.push(format!(
                    "CREATE TABLE IF NOT EXISTS {qualified} (\n{}\n);",
                    col_defs.join(",\n")
                ));
            }
        }

        stmts
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_model::{CanonicalType, ColumnMetadata};
    use proptest::prelude::*;

    #[test]
    fn test_identifier_quoting_escapes_internal_quotes() {
        let pg = GenericSqlDialect::new(DbKind::Pg);
        assert_eq!(pg.quote_ident("col\"name"), "\"col\"\"name\"");

        let my = GenericSqlDialect::new(DbKind::Mysql);
        assert_eq!(my.quote_ident("col`name"), "`col``name`");

        let ms = GenericSqlDialect::new(DbKind::Mssql);
        assert_eq!(ms.quote_ident("col]name"), "[col]]name]");
    }

    #[test]
    fn test_hash_mod_predicates_across_dialects() {
        assert_eq!(
            GenericSqlDialect::new(DbKind::Pg).hash_mod_predicate("\"acct_id\"", 16, 3),
            "MOD(ABS(hashtext(\"acct_id\"::text)::bigint), 16) = 3"
        );
        assert_eq!(
            GenericSqlDialect::new(DbKind::Mysql).hash_mod_predicate("`acct_id`", 16, 3),
            "MOD(CRC32(CAST(`acct_id` AS CHAR)), 16) = 3"
        );
        assert_eq!(
            GenericSqlDialect::new(DbKind::Oracle).hash_mod_predicate("\"ACCT_ID\"", 16, 3),
            "ORA_HASH(TO_CHAR(\"ACCT_ID\"), 15) = 3"
        );
    }

    #[test]
    fn test_ddl_generation_dws_and_mysql() {
        let spec = TargetTableDdlSpec {
            schema: "public".into(),
            table: "txns".into(),
            columns: vec![
                ColumnMetadata {
                    column_name: "id".into(),
                    data_type: "bigint".into(),
                    canonical_type: Some(CanonicalType::Int64),
                    not_null: true,
                    column_default: None,
                    comment: None,
                },
                ColumnMetadata {
                    column_name: "amt".into(),
                    data_type: "numeric(18,2)".into(),
                    canonical_type: Some(CanonicalType::Decimal {
                        precision: Some(18),
                        scale: Some(2),
                    }),
                    not_null: false,
                    column_default: None,
                    comment: None,
                },
            ],
            dist_key_hint: Some("id".into()),
            pk_columns: vec!["id".into()],
            orientation: Some("COLUMN".into()),
        };

        let dws_ddl = GenericSqlDialect::new(DbKind::Dws).generate_create_table_ddl(&spec);
        assert!(dws_ddl[0].contains("DISTRIBUTE BY HASH (\"id\")"));
        assert!(dws_ddl[0].contains("WITH (ORIENTATION = COLUMN)"));

        let my_ddl = GenericSqlDialect::new(DbKind::Mysql).generate_create_table_ddl(&spec);
        assert!(my_ddl[0].contains("ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"));
        assert!(my_ddl[0].contains("`amt` decimal(18,2)"));
    }

    proptest! {
        #[test]
        fn prop_pg_quote_ident_always_balanced(s in "[a-zA-Z0-9_\" ]{1,32}") {
            let quoted = GenericSqlDialect::new(DbKind::Pg).quote_ident(&s);
            prop_assert!(quoted.starts_with('"') && quoted.ends_with('"'));
            let inner = &quoted[1..quoted.len()-1];
            let unescaped = inner.replace("\"\"", "\"");
            prop_assert_eq!(unescaped, s.trim());
        }
    }
}
