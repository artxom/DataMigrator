use migrator_model::{CanonicalType, ConversionSeverity, DbKind, MappedTypeResult};

/// Parse a raw database column type string into the star-topology `CanonicalType`.
pub fn parse_source_type(dialect: DbKind, raw_type: &str) -> CanonicalType {
    let trimmed = raw_type.trim();
    let lower = trimmed.to_lowercase();

    // Unwrap ClickHouse Nullable(...) / LowCardinality(...)
    if dialect == DbKind::Clickhouse {
        if let Some(inner) = strip_wrapper(&lower, "nullable(") {
            return parse_source_type(dialect, inner);
        }
        if let Some(inner) = strip_wrapper(&lower, "lowcardinality(") {
            return parse_source_type(dialect, inner);
        }
    }

    // PG/DWS array suffix `[]`
    if let Some(base) = lower.strip_suffix("[]") {
        return CanonicalType::Array(Box::new(parse_source_type(dialect, base)));
    }

    let is_unsigned = lower.contains("unsigned");
    let clean = lower.replace("unsigned", "").trim().to_string();
    let (base_name, params) = split_type_params(&clean);

    match base_name.as_str() {
        "bool" | "boolean" | "bit" => {
            if base_name == "bit" && params.first().copied().unwrap_or(1) > 1 {
                CanonicalType::Varbinary {
                    length: params.first().copied(),
                }
            } else {
                CanonicalType::Boolean
            }
        }
        "tinyint" | "int1" => {
            if dialect.is_mysql_wire_family() && params.first() == Some(&1) {
                CanonicalType::Boolean
            } else if is_unsigned {
                CanonicalType::UInt8
            } else {
                CanonicalType::Int8
            }
        }
        "smallint" | "int2" | "short" | "smallserial" => {
            if is_unsigned {
                CanonicalType::UInt16
            } else {
                CanonicalType::Int16
            }
        }
        "int" | "integer" | "int4" | "mediumint" | "serial" | "int32" => {
            if is_unsigned {
                CanonicalType::UInt32
            } else {
                CanonicalType::Int32
            }
        }
        "bigint" | "int8" | "bigserial" | "int64" => {
            if is_unsigned {
                CanonicalType::UInt64
            } else {
                CanonicalType::Int64
            }
        }
        "uint8" => CanonicalType::UInt8,
        "uint16" => CanonicalType::UInt16,
        "uint32" => CanonicalType::UInt32,
        "uint64" => CanonicalType::UInt64,
        "int16" => {
            // Note: In Huawei DWS `int16` is 128-bit integer (mapped to numeric(38,0) on PG),
            // whereas in ClickHouse `Int16` is 16-bit signed integer.
            if dialect == DbKind::Dws {
                CanonicalType::Int128
            } else {
                CanonicalType::Int16
            }
        }
        "real" | "float4" | "float" | "float32" | "binary_float" => CanonicalType::Float32,
        "double" | "double precision" | "float8" | "float64" | "binary_double" => {
            CanonicalType::Float64
        }
        "numeric" | "decimal" | "dec" | "number" | "money" | "smallmoney" => {
            if base_name == "money" {
                CanonicalType::Decimal {
                    precision: Some(19),
                    scale: Some(4),
                }
            } else if base_name == "smallmoney" {
                CanonicalType::Decimal {
                    precision: Some(10),
                    scale: Some(4),
                }
            } else {
                let p = params.first().map(|&v| v as u16);
                let s = params.get(1).map(|&v| v as i16);
                CanonicalType::Decimal {
                    precision: p,
                    scale: s,
                }
            }
        }
        "char" | "character" | "nchar" | "bpchar" => CanonicalType::Char {
            length: params.first().copied(),
            byte_semantics: lower.contains(" byte"),
        },
        "varchar" | "character varying" | "varchar2" | "nvarchar" | "nvarchar2" | "string" => {
            if lower.contains("(max)") || (base_name == "string" && params.is_empty()) {
                CanonicalType::Text
            } else {
                CanonicalType::Varchar {
                    length: params.first().copied(),
                    byte_semantics: lower.contains(" byte"),
                }
            }
        }
        "text" | "tinytext" | "mediumtext" | "longtext" | "clob" | "nclob" | "ntext" | "enum"
        | "set" => CanonicalType::Text,
        "binary" => CanonicalType::Binary {
            length: params.first().copied(),
        },
        "varbinary" | "raw" => {
            if lower.contains("(max)") {
                CanonicalType::Blob
            } else {
                CanonicalType::Varbinary {
                    length: params.first().copied(),
                }
            }
        }
        "bytea" | "blob" | "tinyblob" | "mediumblob" | "longblob" | "image" => CanonicalType::Blob,
        "date" | "date32" => {
            // Oracle DATE stores time components (YYYY-MM-DD HH24:MI:SS)!
            if matches!(
                dialect,
                DbKind::Oracle | DbKind::OceanbaseOracle | DbKind::Dm8
            ) {
                CanonicalType::Timestamp {
                    scale: Some(0),
                    with_tz: false,
                }
            } else {
                CanonicalType::Date
            }
        }
        "time" | "time without time zone" => CanonicalType::Time {
            scale: params.first().map(|&v| v as u8),
            with_tz: false,
        },
        "timetz" | "time with time zone" => CanonicalType::Time {
            scale: params.first().map(|&v| v as u8),
            with_tz: true,
        },
        "smalldatetime" => CanonicalType::Timestamp {
            scale: Some(0),
            with_tz: false,
        },
        "timestamp" | "timestamp without time zone" | "datetime" | "datetime2" | "datetime64" => {
            CanonicalType::Timestamp {
                scale: params.first().map(|&v| v as u8),
                with_tz: false,
            }
        }
        "timestamptz"
        | "timestamp with time zone"
        | "timestamp with local time zone"
        | "datetimeoffset" => CanonicalType::Timestamp {
            scale: params.first().map(|&v| v as u8),
            with_tz: true,
        },
        "interval" => CanonicalType::Interval,
        "uuid" | "uniqueidentifier" => CanonicalType::Uuid,
        "jsonb" => CanonicalType::Json { binary: true },
        "json" => CanonicalType::Json { binary: false },
        "xml" => CanonicalType::Xml,
        "inet" | "cidr" => CanonicalType::Inet,
        _ => CanonicalType::Opaque {
            source_dialect: dialect,
            raw_type: trimmed.to_string(),
        },
    }
}

/// Map a source type to the best target dialect SQL type with diagnostic fidelity metadata.
pub fn map_type_to_target(
    source_dialect: DbKind,
    raw_source_type: &str,
    target_dialect: DbKind,
) -> MappedTypeResult {
    let canonical = parse_source_type(source_dialect, raw_source_type);

    // Fast lossless pass-through when source and target are identical dialects.
    if source_dialect == target_dialect && !matches!(canonical, CanonicalType::Opaque { .. }) {
        return MappedTypeResult {
            canonical,
            target_sql_type: raw_source_type.trim().to_string(),
            severity: ConversionSeverity::Lossless,
            note: "同方言无损透传".to_string(),
        };
    }

    let (target_sql_type, severity, note) =
        render_canonical_for_dialect(&canonical, target_dialect);
    MappedTypeResult {
        canonical,
        target_sql_type,
        severity,
        note,
    }
}

pub fn render_canonical_for_dialect(
    ct: &CanonicalType,
    target: DbKind,
) -> (String, ConversionSeverity, String) {
    match target {
        DbKind::Pg | DbKind::Kingbase => render_pg_family(ct, false),
        DbKind::Dws => render_pg_family(ct, true),
        DbKind::Mysql | DbKind::Mariadb | DbKind::Tidb | DbKind::OceanbaseMysql => {
            render_mysql_family(ct)
        }
        DbKind::Oracle | DbKind::OceanbaseOracle | DbKind::Dm8 => render_oracle_family(ct),
        DbKind::Mssql => render_mssql(ct),
        DbKind::Clickhouse => render_clickhouse(ct),
        DbKind::Sqlite | DbKind::LocalFile => render_sqlite(ct),
    }
}

fn render_pg_family(ct: &CanonicalType, is_dws: bool) -> (String, ConversionSeverity, String) {
    match ct {
        CanonicalType::Boolean => (
            "boolean".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int8 => (
            "smallint".into(),
            ConversionSeverity::Lossless,
            "8位整型安全升宽为 smallint".into(),
        ),
        CanonicalType::Int16 => (
            "smallint".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int32 => (
            "integer".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int64 => ("bigint".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int128 => (
            "numeric(38,0)".into(),
            ConversionSeverity::Lossless,
            "128位整型映射为 numeric(38,0)".into(),
        ),
        CanonicalType::UInt8 => (
            "smallint".into(),
            ConversionSeverity::Lossless,
            "无符号升宽防溢出".into(),
        ),
        CanonicalType::UInt16 => (
            "integer".into(),
            ConversionSeverity::Lossless,
            "无符号升宽防溢出".into(),
        ),
        CanonicalType::UInt32 => (
            "bigint".into(),
            ConversionSeverity::Lossless,
            "无符号升宽防溢出".into(),
        ),
        CanonicalType::UInt64 => (
            "numeric(20,0)".into(),
            ConversionSeverity::PrecisionAdjusted,
            "64位无符号整型映射为 numeric(20,0) 防溢出".into(),
        ),
        CanonicalType::Float32 => ("real".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Float64 => (
            "double precision".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Decimal { precision, scale } => match (precision, scale) {
            (Some(p), Some(s)) => (
                format!("numeric({p},{s})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            (Some(p), None) => (
                format!("numeric({p})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => (
                "numeric".into(),
                ConversionSeverity::Lossless,
                String::new(),
            ),
        },
        CanonicalType::Char { length, .. } => match length {
            Some(n) => (
                format!("char({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            None => (
                "char(1)".into(),
                ConversionSeverity::Lossless,
                String::new(),
            ),
        },
        CanonicalType::Varchar { length, .. } => match length {
            Some(n) => (
                format!("varchar({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            None => ("text".into(), ConversionSeverity::Lossless, String::new()),
        },
        CanonicalType::Text => ("text".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Binary { .. } | CanonicalType::Varbinary { .. } | CanonicalType::Blob => {
            ("bytea".into(), ConversionSeverity::Lossless, String::new())
        }
        CanonicalType::Date => ("date".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Time { scale, with_tz } => {
            let tz = if *with_tz {
                "with time zone"
            } else {
                "without time zone"
            };
            let s = scale.map(|v| format!("({})", v.min(6))).unwrap_or_default();
            (
                format!("time{s} {tz}"),
                ConversionSeverity::Lossless,
                String::new(),
            )
        }
        CanonicalType::Timestamp { scale, with_tz } => {
            let tz = if *with_tz {
                "with time zone"
            } else {
                "without time zone"
            };
            let s = scale.map(|v| format!("({})", v.min(6))).unwrap_or_default();
            (
                format!("timestamp{s} {tz}"),
                ConversionSeverity::Lossless,
                String::new(),
            )
        }
        CanonicalType::Interval => (
            "interval".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Uuid => {
            if is_dws {
                (
                    "varchar(64)".into(),
                    ConversionSeverity::SemanticWarning,
                    "DWS 兼容模式将 uuid 转为 varchar(64)".into(),
                )
            } else {
                ("uuid".into(), ConversionSeverity::Lossless, String::new())
            }
        }
        CanonicalType::Json { binary } => {
            if *binary && !is_dws {
                ("jsonb".into(), ConversionSeverity::Lossless, String::new())
            } else {
                ("json".into(), ConversionSeverity::Lossless, String::new())
            }
        }
        CanonicalType::Xml => ("xml".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Inet => ("inet".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Array(inner) => {
            let (inner_sql, sev, note) = render_pg_family(inner, is_dws);
            (format!("{inner_sql}[]"), sev, note)
        }
        CanonicalType::Opaque { raw_type, .. } => (
            "text".into(),
            ConversionSeverity::ManualRequired,
            format!("未识别源类型 `{raw_type}`，已兜底为 text，请人工核对"),
        ),
    }
}

fn render_mysql_family(ct: &CanonicalType) -> (String, ConversionSeverity, String) {
    match ct {
        CanonicalType::Boolean => (
            "tinyint(1)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int8 => (
            "tinyint".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int16 => (
            "smallint".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int32 => ("int".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int64 => ("bigint".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int128 => (
            "decimal(38,0)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::UInt8 => (
            "tinyint unsigned".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::UInt16 => (
            "smallint unsigned".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::UInt32 => (
            "int unsigned".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::UInt64 => (
            "bigint unsigned".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Float32 => ("float".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Float64 => ("double".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Decimal { precision, scale } => match (precision, scale) {
            (Some(p), Some(s)) => (
                format!("decimal({},{})", (*p).min(65), (*s).clamp(0, 30)),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            (Some(p), None) => (
                format!("decimal({},0)", (*p).min(65)),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => (
                "decimal(38,10)".into(),
                ConversionSeverity::PrecisionAdjusted,
                "无精度 numeric 已设为 decimal(38,10)".into(),
            ),
        },
        CanonicalType::Char { length, .. } => {
            let n = length.unwrap_or(1);
            if n <= 255 {
                (
                    format!("char({n})"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            } else {
                (
                    format!("varchar({n})"),
                    ConversionSeverity::PrecisionAdjusted,
                    "超 255 定长转为 varchar".into(),
                )
            }
        }
        CanonicalType::Varchar { length, .. } => match length {
            Some(n) if *n <= 4096 => (
                format!("varchar({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            Some(n) if *n <= 16000 => (
                format!("varchar({n})"),
                ConversionSeverity::SemanticWarning,
                "较长 varchar 请留意 MySQL 行宽 65535B 限制".into(),
            ),
            _ => (
                "longtext".into(),
                ConversionSeverity::Lossless,
                String::new(),
            ),
        },
        CanonicalType::Text
        | CanonicalType::Xml
        | CanonicalType::Interval
        | CanonicalType::Array(_) => (
            "longtext".into(),
            ConversionSeverity::SemanticWarning,
            String::new(),
        ),
        CanonicalType::Binary { length } => {
            let n = length.unwrap_or(16).min(255);
            (
                format!("binary({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            )
        }
        CanonicalType::Varbinary { length } => match length {
            Some(n) if *n <= 16384 => (
                format!("varbinary({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => (
                "longblob".into(),
                ConversionSeverity::Lossless,
                String::new(),
            ),
        },
        CanonicalType::Blob => (
            "longblob".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Date => ("date".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Time { scale, .. } => {
            let s = scale.map(|v| format!("({})", v.min(6))).unwrap_or_default();
            (
                format!("time{s}"),
                ConversionSeverity::Lossless,
                String::new(),
            )
        }
        CanonicalType::Timestamp { scale, with_tz } => {
            let s = scale.map(|v| format!("({})", v.min(6))).unwrap_or_default();
            if *with_tz {
                (
                    format!("datetime{s}"),
                    ConversionSeverity::SemanticWarning,
                    "带时区时间转为 MySQL datetime(避免 2038 年 timestamp 上限)".into(),
                )
            } else {
                (
                    format!("datetime{s}"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            }
        }
        CanonicalType::Uuid => (
            "char(36)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Json { .. } => ("json".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Inet => (
            "varchar(64)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Opaque { raw_type, .. } => (
            "longtext".into(),
            ConversionSeverity::ManualRequired,
            format!("未识别源类型 `{raw_type}`，已兜底为 longtext"),
        ),
    }
}

fn render_oracle_family(ct: &CanonicalType) -> (String, ConversionSeverity, String) {
    match ct {
        CanonicalType::Boolean => (
            "NUMBER(1)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int8 => (
            "NUMBER(3)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int16 | CanonicalType::UInt8 => (
            "NUMBER(5)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int32 | CanonicalType::UInt16 => (
            "NUMBER(10)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int64 | CanonicalType::UInt32 => (
            "NUMBER(19)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::UInt64 => (
            "NUMBER(20)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int128 => (
            "NUMBER(38)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Float32 => (
            "BINARY_FLOAT".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Float64 => (
            "BINARY_DOUBLE".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Decimal { precision, scale } => match (precision, scale) {
            (Some(p), Some(s)) => (
                format!("NUMBER({},{})", (*p).min(38), s),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            (Some(p), None) => (
                format!("NUMBER({})", (*p).min(38)),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => ("NUMBER".into(), ConversionSeverity::Lossless, String::new()),
        },
        CanonicalType::Char { length, .. } => (
            format!("CHAR({} CHAR)", length.unwrap_or(1).min(2000)),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Varchar { length, .. } => match length {
            Some(n) if *n <= 4000 => (
                format!("VARCHAR2({n} CHAR)"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => ("CLOB".into(), ConversionSeverity::Lossless, String::new()),
        },
        CanonicalType::Text
        | CanonicalType::Json { .. }
        | CanonicalType::Xml
        | CanonicalType::Array(_) => (
            "CLOB".into(),
            ConversionSeverity::SemanticWarning,
            String::new(),
        ),
        CanonicalType::Binary { length } | CanonicalType::Varbinary { length } => match length {
            Some(n) if *n <= 2000 => (
                format!("RAW({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => ("BLOB".into(), ConversionSeverity::Lossless, String::new()),
        },
        CanonicalType::Blob => ("BLOB".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Date => ("DATE".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Time { .. } => (
            "VARCHAR2(32)".into(),
            ConversionSeverity::SemanticWarning,
            "Oracle 无独立 TIME 类型，转为 VARCHAR2(32)".into(),
        ),
        CanonicalType::Timestamp { scale, with_tz } => {
            let s = scale.map(|v| format!("({})", v.min(9))).unwrap_or_default();
            if *with_tz {
                (
                    format!("TIMESTAMP{s} WITH TIME ZONE"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            } else {
                (
                    format!("TIMESTAMP{s}"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            }
        }
        CanonicalType::Interval => (
            "VARCHAR2(64)".into(),
            ConversionSeverity::SemanticWarning,
            String::new(),
        ),
        CanonicalType::Uuid => (
            "VARCHAR2(36)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Inet => (
            "VARCHAR2(64)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Opaque { raw_type, .. } => (
            "CLOB".into(),
            ConversionSeverity::ManualRequired,
            format!("未识别源类型 `{raw_type}`，已兜底为 CLOB"),
        ),
    }
}

fn render_mssql(ct: &CanonicalType) -> (String, ConversionSeverity, String) {
    match ct {
        CanonicalType::Boolean => ("bit".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int8 | CanonicalType::Int16 | CanonicalType::UInt8 => (
            "smallint".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Int32 | CanonicalType::UInt16 => {
            ("int".into(), ConversionSeverity::Lossless, String::new())
        }
        CanonicalType::Int64 | CanonicalType::UInt32 => {
            ("bigint".into(), ConversionSeverity::Lossless, String::new())
        }
        CanonicalType::UInt64 => (
            "decimal(20,0)".into(),
            ConversionSeverity::PrecisionAdjusted,
            String::new(),
        ),
        CanonicalType::Int128 => (
            "decimal(38,0)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Float32 => ("real".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Float64 => ("float".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Decimal { precision, scale } => match (precision, scale) {
            (Some(p), Some(s)) => (
                format!("decimal({},{})", (*p).min(38), (*s).clamp(0, 38)),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => (
                "decimal(38,10)".into(),
                ConversionSeverity::PrecisionAdjusted,
                String::new(),
            ),
        },
        CanonicalType::Char { length, .. } => (
            format!("nchar({})", length.unwrap_or(1).min(4000)),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Varchar { length, .. } => match length {
            Some(n) if *n <= 4000 => (
                format!("nvarchar({n})"),
                ConversionSeverity::Lossless,
                String::new(),
            ),
            _ => (
                "nvarchar(max)".into(),
                ConversionSeverity::Lossless,
                String::new(),
            ),
        },
        CanonicalType::Text
        | CanonicalType::Json { .. }
        | CanonicalType::Interval
        | CanonicalType::Inet
        | CanonicalType::Array(_) => (
            "nvarchar(max)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Xml => ("xml".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Binary { .. } | CanonicalType::Varbinary { .. } | CanonicalType::Blob => (
            "varbinary(max)".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Date => ("date".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Time { scale, .. } => (
            format!("time({})", scale.unwrap_or(6).min(7)),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Timestamp { scale, with_tz } => {
            let s = scale.unwrap_or(6).min(7);
            if *with_tz {
                (
                    format!("datetimeoffset({s})"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            } else {
                (
                    format!("datetime2({s})"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            }
        }
        CanonicalType::Uuid => (
            "uniqueidentifier".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Opaque { raw_type, .. } => (
            "nvarchar(max)".into(),
            ConversionSeverity::ManualRequired,
            format!("未识别源类型 `{raw_type}`"),
        ),
    }
}

fn render_clickhouse(ct: &CanonicalType) -> (String, ConversionSeverity, String) {
    match ct {
        CanonicalType::Boolean => ("Bool".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int8 => ("Int8".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int16 => ("Int16".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int32 => ("Int32".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int64 => ("Int64".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Int128 => ("Int128".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::UInt8 => ("UInt8".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::UInt16 => ("UInt16".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::UInt32 => ("UInt32".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::UInt64 => ("UInt64".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Float32 => (
            "Float32".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Float64 => (
            "Float64".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Decimal { precision, scale } => (
            format!(
                "Decimal({},{})",
                precision.unwrap_or(38).min(76),
                scale.unwrap_or(10).clamp(0, 38)
            ),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Date => ("Date32".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Timestamp { scale, with_tz } => {
            let s = scale.unwrap_or(3).min(6);
            if *with_tz {
                (
                    format!("DateTime64({s}, 'UTC')"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            } else {
                (
                    format!("DateTime64({s})"),
                    ConversionSeverity::Lossless,
                    String::new(),
                )
            }
        }
        CanonicalType::Uuid => ("UUID".into(), ConversionSeverity::Lossless, String::new()),
        CanonicalType::Array(inner) => {
            let (inner_sql, sev, note) = render_clickhouse(inner);
            (format!("Array({inner_sql})"), sev, note)
        }
        _ => ("String".into(), ConversionSeverity::Lossless, String::new()),
    }
}

fn render_sqlite(ct: &CanonicalType) -> (String, ConversionSeverity, String) {
    match ct {
        CanonicalType::Boolean
        | CanonicalType::Int8
        | CanonicalType::Int16
        | CanonicalType::Int32
        | CanonicalType::Int64
        | CanonicalType::UInt8
        | CanonicalType::UInt16
        | CanonicalType::UInt32 => (
            "INTEGER".into(),
            ConversionSeverity::Lossless,
            String::new(),
        ),
        CanonicalType::Float32 | CanonicalType::Float64 => {
            ("REAL".into(), ConversionSeverity::Lossless, String::new())
        }
        CanonicalType::Binary { .. } | CanonicalType::Varbinary { .. } | CanonicalType::Blob => {
            ("BLOB".into(), ConversionSeverity::Lossless, String::new())
        }
        // Store Decimal/UInt64/Int128/Dates/Timestamps as TEXT in SQLite so banking balances never lose precision!
        CanonicalType::Decimal { .. } | CanonicalType::UInt64 | CanonicalType::Int128 => (
            "TEXT".into(),
            ConversionSeverity::Lossless,
            "精确数值在 SQLite 中以 TEXT 保真存储".into(),
        ),
        _ => ("TEXT".into(), ConversionSeverity::Lossless, String::new()),
    }
}

fn strip_wrapper<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.starts_with(prefix) && s.ends_with(')') {
        Some(&s[prefix.len()..s.len() - 1])
    } else {
        None
    }
}

fn split_type_params(s: &str) -> (String, Vec<u32>) {
    if let Some(open) = s.find('(') {
        if let Some(close) = s[open..].find(')') {
            let before = s[..open].trim();
            let after = s[open + close + 1..].trim();
            let full_name = if after.is_empty() {
                before.to_string()
            } else {
                format!("{before} {after}")
            };
            let inner = &s[open + 1..open + close];
            let params = inner
                .split(',')
                .filter_map(|p| {
                    p.split_whitespace()
                        .next()
                        .and_then(|num| num.parse::<u32>().ok())
                })
                .collect();
            return (full_name, params);
        }
    }
    (s.trim().to_string(), Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn test_dws_to_pg_legacy_rules() {
        assert_eq!(
            map_type_to_target(DbKind::Dws, "nvarchar2(128)", DbKind::Pg).target_sql_type,
            "varchar(128)"
        );
        assert_eq!(
            map_type_to_target(DbKind::Dws, "varchar2(64)", DbKind::Pg).target_sql_type,
            "varchar(64)"
        );
        assert_eq!(
            map_type_to_target(DbKind::Dws, "smalldatetime", DbKind::Pg).target_sql_type,
            "timestamp(0) without time zone"
        );
        assert_eq!(
            map_type_to_target(DbKind::Dws, "tinyint", DbKind::Pg).target_sql_type,
            "smallint"
        );
        assert_eq!(
            map_type_to_target(DbKind::Dws, "blob", DbKind::Pg).target_sql_type,
            "bytea"
        );
        assert_eq!(
            map_type_to_target(DbKind::Dws, "clob", DbKind::Pg).target_sql_type,
            "text"
        );
        assert_eq!(
            map_type_to_target(DbKind::Dws, "int16", DbKind::Pg).target_sql_type,
            "numeric(38,0)"
        );
        assert_eq!(
            map_type_to_target(DbKind::Pg, "uuid", DbKind::Dws).target_sql_type,
            "varchar(64)"
        );
    }

    #[test]
    fn test_oracle_date_preserves_time_in_pg_and_mysql() {
        assert_eq!(
            map_type_to_target(DbKind::Oracle, "DATE", DbKind::Pg).target_sql_type,
            "timestamp(0) without time zone"
        );
        assert_eq!(
            map_type_to_target(DbKind::Oracle, "DATE", DbKind::Mysql).target_sql_type,
            "datetime(0)"
        );
    }

    #[test]
    fn test_mysql_unsigned_bigint_widens_safely_in_pg() {
        let res = map_type_to_target(DbKind::Mysql, "bigint unsigned", DbKind::Pg);
        assert_eq!(res.target_sql_type, "numeric(20,0)");
        assert_eq!(res.severity, ConversionSeverity::PrecisionAdjusted);
    }

    #[test]
    fn test_decimal_precision_never_loses_scale_across_dialects() {
        for (src, tgt, expected) in [
            (DbKind::Pg, DbKind::Mysql, "decimal(28,8)"),
            (DbKind::Mysql, DbKind::Pg, "numeric(28,8)"),
            (DbKind::Pg, DbKind::Oracle, "NUMBER(28,8)"),
            (DbKind::Oracle, DbKind::Mssql, "decimal(28,8)"),
            (DbKind::Pg, DbKind::Clickhouse, "Decimal(28,8)"),
        ] {
            let res = map_type_to_target(src, "numeric(28,8)", tgt);
            assert_eq!(res.target_sql_type, expected);
        }
    }

    proptest! {
        #[test]
        fn prop_varchar_length_preserved_pg_mysql(len in 1u32..4000u32) {
            let src = format!("varchar({len})");
            let mapped = map_type_to_target(DbKind::Pg, &src, DbKind::Mysql);
            prop_assert_eq!(mapped.target_sql_type, format!("varchar({len})"));
        }
    }
}
