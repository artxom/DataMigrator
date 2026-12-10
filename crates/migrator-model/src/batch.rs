use crate::CanonicalType;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Typed scalar value used inside heterogeneous batches (preserving exact decimal & binary fidelity).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CellValue {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    /// Exact decimal text representation to prevent IEEE-754 precision loss on banking balances.
    Decimal(String),
    Text(String),
    Bytes(Vec<u8>),
    /// ISO-8601 date (`YYYY-MM-DD`).
    Date(String),
    /// ISO-8601 time (`HH:MM:SS[.ffffff]`).
    Time(String),
    /// ISO-8601 timestamp (`YYYY-MM-DD HH:MM:SS[.ffffff][+ZZ:ZZ]`).
    Timestamp(String),
    Json(String),
    Uuid(String),
}

impl CellValue {
    pub fn estimated_bytes(&self) -> usize {
        match self {
            CellValue::Null => 1,
            CellValue::Bool(_) => 1,
            CellValue::Int64(_) | CellValue::UInt64(_) | CellValue::Float64(_) => 8,
            CellValue::Decimal(s)
            | CellValue::Text(s)
            | CellValue::Date(s)
            | CellValue::Time(s)
            | CellValue::Timestamp(s)
            | CellValue::Json(s)
            | CellValue::Uuid(s) => s.len() + 8,
            CellValue::Bytes(b) => b.len() + 8,
        }
    }

    pub fn to_csv_string(&self) -> Option<String> {
        match self {
            CellValue::Null => None,
            CellValue::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
            CellValue::Int64(v) => Some(v.to_string()),
            CellValue::UInt64(v) => Some(v.to_string()),
            CellValue::Float64(v) => Some(v.to_string()),
            CellValue::Decimal(s)
            | CellValue::Text(s)
            | CellValue::Date(s)
            | CellValue::Time(s)
            | CellValue::Timestamp(s)
            | CellValue::Json(s)
            | CellValue::Uuid(s) => Some(s.clone()),
            CellValue::Bytes(b) => {
                // Hex escape format compatible with PG/DWS COPY (`\x...`) and portable text archive.
                let mut out = String::with_capacity(2 + b.len() * 2);
                out.push_str("\\x");
                for byte in b {
                    out.push_str(&format!("{byte:02x}"));
                }
                Some(out)
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchColumnSpec {
    pub name: String,
    pub canonical_type: CanonicalType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchSchema {
    pub columns: Vec<BatchColumnSpec>,
}

/// Columnar-oriented batch for Tier 3 heterogeneous streaming with bounded memory accounting.
#[derive(Debug, Clone)]
pub struct CanonicalBatch {
    pub schema: Arc<BatchSchema>,
    /// Columns[col_idx][row_idx] for cache-friendly vectorized transforms.
    pub columns: Vec<Vec<CellValue>>,
    pub row_count: usize,
    pub estimated_bytes: usize,
}

impl CanonicalBatch {
    pub fn from_rows(schema: Arc<BatchSchema>, rows: Vec<Vec<CellValue>>) -> Self {
        let col_count = schema.columns.len();
        let row_count = rows.len();
        let mut columns = vec![Vec::with_capacity(row_count); col_count];
        let mut estimated_bytes = 0usize;

        for row in rows {
            for (c_idx, cell) in row.into_iter().enumerate() {
                if c_idx < col_count {
                    estimated_bytes += cell.estimated_bytes();
                    columns[c_idx].push(cell);
                }
            }
        }

        Self {
            schema,
            columns,
            row_count,
            estimated_bytes,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    pub fn row_iter(&self) -> impl Iterator<Item = Vec<&CellValue>> {
        (0..self.row_count).map(move |r| self.columns.iter().map(|col| &col[r]).collect())
    }
}
