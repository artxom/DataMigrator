use crate::{map_type_to_target, GenericSqlDialect};
use migrator_model::{
    ColumnMappingRow, ColumnMetadata, ConversionSeverity, DbKind, SchemaDiffItem, SchemaDiffReport,
    TableSchemaIR, VisualColumnMapping,
};
use migrator_spi::{SqlDialect, TargetTableDdlSpec};
use std::collections::HashMap;

/// Build visual Source <-> Target column alignment & auto-create DDL preview.
pub fn build_visual_mapping(
    src_schema_ir: &TableSchemaIR,
    tgt_dialect: DbKind,
    tgt_schema: &str,
    tgt_table: &str,
    tgt_columns_opt: Option<&[ColumnMetadata]>,
) -> VisualColumnMapping {
    let target_exists = tgt_columns_opt.is_some();
    let tgt_cols = tgt_columns_opt.unwrap_or(&[]);

    let tgt_exact: HashMap<&str, &ColumnMetadata> = tgt_cols
        .iter()
        .map(|c| (c.column_name.as_str(), c))
        .collect();
    let tgt_lower: HashMap<String, &ColumnMetadata> = tgt_cols
        .iter()
        .map(|c| (c.column_name.trim().to_lowercase(), c))
        .collect();

    let mut mapping_rows = Vec::with_capacity(src_schema_ir.columns.len());
    let mut ddl_cols = Vec::with_capacity(src_schema_ir.columns.len());

    for (idx, scol) in src_schema_ir.columns.iter().enumerate() {
        let mapped = map_type_to_target(src_schema_ir.dialect, &scol.data_type, tgt_dialect);
        let (t_name, t_type, enabled, status, severity) = if !target_exists {
            let note = if mapped.note.is_empty() {
                "目标表不存在 -> 将自动建表映射".to_string()
            } else {
                format!("目标表不存在 -> 自动建表 ({})", mapped.note)
            };
            (
                scol.column_name.clone(),
                mapped.target_sql_type.clone(),
                true,
                note,
                mapped.severity,
            )
        } else if let Some(exact) = tgt_exact.get(scol.column_name.as_str()) {
            (
                exact.column_name.clone(),
                exact.data_type.clone(),
                true,
                "精准匹配 (Exact Match)".to_string(),
                ConversionSeverity::Lossless,
            )
        } else if let Some(ci) = tgt_lower.get(&scol.column_name.trim().to_lowercase()) {
            (
                ci.column_name.clone(),
                ci.data_type.clone(),
                true,
                format!("大小写自动对齐 (-> {})", ci.column_name),
                ConversionSeverity::Lossless,
            )
        } else {
            (
                String::new(),
                "-".to_string(),
                false,
                "目标表无此列 (已自动取消勾选)".to_string(),
                ConversionSeverity::SemanticWarning,
            )
        };

        ddl_cols.push(ColumnMetadata {
            column_name: if t_name.is_empty() {
                scol.column_name.clone()
            } else {
                t_name.clone()
            },
            data_type: mapped.target_sql_type.clone(),
            canonical_type: Some(mapped.canonical.clone()),
            not_null: scol.not_null,
            column_default: None,
            comment: scol.comment.clone(),
        });

        mapping_rows.push(ColumnMappingRow {
            index: idx + 1,
            enabled,
            src_col: scol.column_name.clone(),
            src_type: scol.data_type.clone(),
            tgt_col: if t_name.is_empty() {
                scol.column_name.clone()
            } else {
                t_name
            },
            tgt_type: t_type,
            not_null: scol.not_null,
            status,
            severity,
            transform: "NONE".to_string(),
        });
    }

    let tgt_sql_dialect = GenericSqlDialect::new(tgt_dialect);
    let dist_hint = if !src_schema_ir.dist_key.is_empty() {
        Some(src_schema_ir.dist_key.clone())
    } else if !src_schema_ir.pk_col.is_empty() {
        Some(src_schema_ir.pk_col.clone())
    } else {
        None
    };
    let pk_cols = if src_schema_ir.pk_col.is_empty() {
        vec![]
    } else {
        vec![src_schema_ir.pk_col.clone()]
    };
    let ddl_spec = TargetTableDdlSpec {
        schema: tgt_schema.to_string(),
        table: tgt_table.to_string(),
        columns: ddl_cols,
        dist_key_hint: dist_hint,
        pk_columns: pk_cols,
        orientation: None,
    };
    let ddl_preview = tgt_sql_dialect
        .generate_create_table_ddl(&ddl_spec)
        .join("\n");

    VisualColumnMapping {
        source_schema: src_schema_ir.schema.clone(),
        source_table: src_schema_ir.table.clone(),
        target_schema: tgt_schema.to_string(),
        target_table: tgt_table.to_string(),
        source_dialect: src_schema_ir.dialect,
        target_dialect: tgt_dialect,
        target_exists,
        dist_key: src_schema_ir.dist_key.clone(),
        pk_col: src_schema_ir.pk_col.clone(),
        recommended_col: src_schema_ir.recommended_col.clone(),
        recommended_mode: src_schema_ir.recommended_mode.clone(),
        mapping_rows,
        ddl_preview,
    }
}

/// Compare two table schemas (potentially across heterogeneous dialects) and synthesize safe ALTER SQL.
pub fn compute_schema_diff(
    src: &TableSchemaIR,
    tgt: &TableSchemaIR,
    tgt_dialect: DbKind,
) -> SchemaDiffReport {
    let dialect = GenericSqlDialect::new(tgt_dialect);
    let qualified_tgt = dialect.qualify_table(&tgt.schema, &tgt.table);

    let tgt_map: HashMap<String, &ColumnMetadata> = tgt
        .columns
        .iter()
        .map(|c| (c.column_name.trim().to_lowercase(), c))
        .collect();
    let src_map: HashMap<String, &ColumnMetadata> = src
        .columns
        .iter()
        .map(|c| (c.column_name.trim().to_lowercase(), c))
        .collect();

    let mut items = Vec::new();
    let mut alter_stmts = Vec::new();

    for scol in &src.columns {
        let key = scol.column_name.trim().to_lowercase();
        let mapped = map_type_to_target(src.dialect, &scol.data_type, tgt_dialect);
        match tgt_map.get(&key) {
            None => {
                let col_q = dialect.quote_ident(&scol.column_name);
                let sql = format!(
                    "ALTER TABLE {qualified_tgt} ADD COLUMN {col_q} {};",
                    mapped.target_sql_type
                );
                alter_stmts.push(sql.clone());
                items.push(SchemaDiffItem {
                    column_name: scol.column_name.clone(),
                    diff_kind: "SOURCE_ONLY".to_string(),
                    source_type: Some(scol.data_type.clone()),
                    target_type: None,
                    suggested_sql: Some(sql),
                });
            }
            Some(tcol) => {
                let t_canon = crate::parse_source_type(tgt.dialect, &tcol.data_type);
                if t_canon != mapped.canonical {
                    let col_q = dialect.quote_ident(&tcol.column_name);
                    let sql = if tgt_dialect.is_mysql_wire_family() {
                        format!(
                            "ALTER TABLE {qualified_tgt} MODIFY COLUMN {col_q} {};",
                            mapped.target_sql_type
                        )
                    } else {
                        format!(
                            "ALTER TABLE {qualified_tgt} ALTER COLUMN {col_q} TYPE {};",
                            mapped.target_sql_type
                        )
                    };
                    alter_stmts.push(sql.clone());
                    items.push(SchemaDiffItem {
                        column_name: scol.column_name.clone(),
                        diff_kind: "TYPE_MISMATCH".to_string(),
                        source_type: Some(scol.data_type.clone()),
                        target_type: Some(tcol.data_type.clone()),
                        suggested_sql: Some(sql),
                    });
                } else if scol.not_null != tcol.not_null {
                    items.push(SchemaDiffItem {
                        column_name: scol.column_name.clone(),
                        diff_kind: "NULLABLE_MISMATCH".to_string(),
                        source_type: Some(format!(
                            "{} ({})",
                            scol.data_type,
                            if scol.not_null { "NOT NULL" } else { "NULL" }
                        )),
                        target_type: Some(format!(
                            "{} ({})",
                            tcol.data_type,
                            if tcol.not_null { "NOT NULL" } else { "NULL" }
                        )),
                        suggested_sql: None,
                    });
                } else {
                    items.push(SchemaDiffItem {
                        column_name: scol.column_name.clone(),
                        diff_kind: "MATCHED".to_string(),
                        source_type: Some(scol.data_type.clone()),
                        target_type: Some(tcol.data_type.clone()),
                        suggested_sql: None,
                    });
                }
            }
        }
    }

    for tcol in &tgt.columns {
        let key = tcol.column_name.trim().to_lowercase();
        if !src_map.contains_key(&key) {
            items.push(SchemaDiffItem {
                column_name: tcol.column_name.clone(),
                diff_kind: "TARGET_ONLY".to_string(),
                source_type: None,
                target_type: Some(tcol.data_type.clone()),
                suggested_sql: None,
            });
        }
    }

    SchemaDiffReport {
        source_table: format!("{}.{}", src.schema, src.table),
        target_table: format!("{}.{}", tgt.schema, tgt.table),
        items,
        alter_script: alter_stmts.join("\n"),
    }
}
