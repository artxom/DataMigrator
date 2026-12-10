use crate::DbKind;
use serde::{Deserialize, Serialize};

/// Star-topology intermediate type representation (IR) for heterogeneous DB migration.
/// Reduces mapping complexity from O(N^2) to O(2N) while preserving lossless precision semantics.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CanonicalType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Decimal {
        precision: Option<u16>,
        scale: Option<i16>,
    },
    Char {
        length: Option<u32>,
        byte_semantics: bool,
    },
    Varchar {
        length: Option<u32>,
        byte_semantics: bool,
    },
    Text,
    Binary {
        length: Option<u32>,
    },
    Varbinary {
        length: Option<u32>,
    },
    Blob,
    Date,
    Time {
        scale: Option<u8>,
        with_tz: bool,
    },
    Timestamp {
        scale: Option<u8>,
        with_tz: bool,
    },
    Interval,
    Uuid,
    Json {
        binary: bool,
    },
    Xml,
    Inet,
    Array(Box<CanonicalType>),
    Opaque {
        source_dialect: DbKind,
        raw_type: String,
    },
}

/// Diagnostic fidelity level when converting a source column type to a target dialect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConversionSeverity {
    Lossless,
    PrecisionAdjusted,
    SemanticWarning,
    ManualRequired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MappedTypeResult {
    pub canonical: CanonicalType,
    pub target_sql_type: String,
    pub severity: ConversionSeverity,
    pub note: String,
}
