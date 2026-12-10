//! Local File Archive engine supporting `.csv`, `.csv.gz` (levels 1/6), and `.csv.zst`,
//! with atomic `.part` -> `rename` writes, unified `manifest.json`, and backward compatibility
//! with legacy Python v5.0 `table_metadata_*.json` backups.

use chrono::Local;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use migrator_model::{
    BatchColumnSpec, BatchSchema, CanonicalBatch, CanonicalType, CellValue, ColumnMetadata,
    ConstraintMetadata, DbKind, IndexMetadata, MigratorError, MigratorResult, TableSchemaIR,
};
use migrator_pipeline::{CsvRowCounter, LiveShardCounters};
use migrator_type_system::parse_source_type;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveFormat {
    Csv,
    CsvGzFast,
    CsvGzStandard,
    CsvZst,
}

impl ArchiveFormat {
    pub fn from_tuning(archive_format: Option<&str>, gzip_level: u32) -> Self {
        if let Some(fmt) = archive_format {
            match fmt.trim().to_lowercase().as_str() {
                "csv_zst" | "zst" | "zstd" => return Self::CsvZst,
                "csv" | "raw" => return Self::Csv,
                "csv_gz_6" | "gz6" => return Self::CsvGzStandard,
                "csv_gz" | "gz" | "gz1" => return Self::CsvGzFast,
                _ => {}
            }
        }
        match gzip_level {
            0 => Self::Csv,
            6..=9 => Self::CsvGzStandard,
            _ => Self::CsvGzFast,
        }
    }

    pub fn extension(&self) -> &'static str {
        match self {
            Self::Csv => ".csv",
            Self::CsvGzFast | Self::CsvGzStandard => ".csv.gz",
            Self::CsvZst => ".csv.zst",
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Csv => "无压缩极速 CSV",
            Self::CsvGzFast => "Gzip Lv.1 (极速压缩)",
            Self::CsvGzStandard => "Gzip Lv.6 (标准压缩)",
            Self::CsvZst => "Zstd Lv.3 (现代高压缩极速)",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveManifest {
    pub format_version: u32,
    pub created_at: String,
    pub source_dialect: DbKind,
    pub source_schema: String,
    pub source_table: String,
    pub archive_format: ArchiveFormat,
    pub columns: Vec<ColumnMetadata>,
    pub dist_key: String,
    pub pk_col: String,
    pub constraints: Vec<ConstraintMetadata>,
    pub indexes: Vec<IndexMetadata>,
}

/// Legacy v5.0 `table_metadata_*.json` compatibility format.
#[derive(Debug, Deserialize)]
struct LegacyV5Metadata {
    #[serde(default)]
    schema: String,
    #[serde(default)]
    table: String,
    #[serde(default)]
    columns: Vec<ColumnMetadata>,
    #[serde(default)]
    constraints: Vec<ConstraintMetadata>,
    #[serde(default)]
    indexes: Vec<IndexMetadata>,
}

pub fn sanitize_filename_segment(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Validate a local directory path against path traversal (`..`).
pub fn validate_local_dir(raw_dir: &str) -> MigratorResult<PathBuf> {
    let clean = raw_dir.trim();
    if clean.is_empty() {
        return Err(MigratorError::Validation("本地目录路径不能为空".into()));
    }
    let normalized = clean.replace('\\', "/");
    if normalized.split('/').any(|seg| seg == "..") {
        return Err(MigratorError::Security(
            "目录路径不允许包含 '..' 相对跳转".into(),
        ));
    }
    let path = PathBuf::from(clean);
    if path.is_absolute() {
        Ok(path)
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

/// Write unified `manifest.json` + v5-compatible `table_metadata_*.json` and `index_backup_*.json`.
pub fn write_archive_manifest(
    output_dir: &Path,
    schema_ir: &TableSchemaIR,
    format: ArchiveFormat,
) -> MigratorResult<PathBuf> {
    fs::create_dir_all(output_dir)?;
    let now = Local::now().format("%Y-%m-%dT%H:%M:%S").to_string();
    let manifest = ArchiveManifest {
        format_version: 2,
        created_at: now.clone(),
        source_dialect: schema_ir.dialect,
        source_schema: schema_ir.schema.clone(),
        source_table: schema_ir.table.clone(),
        archive_format: format,
        columns: schema_ir.columns.clone(),
        dist_key: schema_ir.dist_key.clone(),
        pk_col: schema_ir.pk_col.clone(),
        constraints: schema_ir.constraints.clone(),
        indexes: schema_ir.indexes.clone(),
    };
    let manifest_path = output_dir.join("manifest.json");
    let json_text = serde_json::to_string_pretty(&manifest)?;
    fs::write(&manifest_path, &json_text)?;

    // Also emit v5-compatible table_metadata & index_backup JSON files
    let safe_sch = sanitize_filename_segment(&schema_ir.schema);
    let safe_tbl = sanitize_filename_segment(&schema_ir.table);
    let meta_path = output_dir.join(format!("table_metadata_{safe_sch}_{safe_tbl}.json"));
    let v5_meta = serde_json::json!({
        "schema": schema_ir.schema,
        "table": schema_ir.table,
        "extracted_at": now,
        "columns": schema_ir.columns,
        "constraints": schema_ir.constraints,
        "indexes": schema_ir.indexes,
    });
    fs::write(meta_path, serde_json::to_string_pretty(&v5_meta)?)?;

    let idx_path = output_dir.join(format!("index_backup_{safe_sch}_{safe_tbl}.json"));
    let idx_payload = serde_json::json!({
        "schema": schema_ir.schema,
        "table": schema_ir.table,
        "backed_up_at": now,
        "constraints": schema_ir.constraints,
        "indexes": schema_ir.indexes,
    });
    fs::write(idx_path, serde_json::to_string_pretty(&idx_payload)?)?;

    Ok(manifest_path)
}

/// Load `manifest.json` if present, otherwise gracefully fall back to legacy v5 `table_metadata_*.json`.
pub fn load_archive_manifest(backup_dir: &Path) -> MigratorResult<Option<ArchiveManifest>> {
    let manifest_path = backup_dir.join("manifest.json");
    if manifest_path.is_file() {
        let text = fs::read_to_string(&manifest_path)?;
        let m: ArchiveManifest = serde_json::from_str(&text)?;
        return Ok(Some(m));
    }

    // Legacy v5 fallback
    let mut legacy_files: Vec<PathBuf> = fs::read_dir(backup_dir)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|s| s.starts_with("table_metadata_") && s.ends_with(".json"))
                .unwrap_or(false)
        })
        .collect();
    legacy_files.sort();

    if let Some(first) = legacy_files.first() {
        let text = fs::read_to_string(first)?;
        let legacy: LegacyV5Metadata = serde_json::from_str(&text)?;
        return Ok(Some(ArchiveManifest {
            format_version: 1,
            created_at: String::new(),
            source_dialect: DbKind::Pg,
            source_schema: legacy.schema,
            source_table: legacy.table,
            archive_format: ArchiveFormat::CsvGzFast,
            columns: legacy.columns,
            dist_key: String::new(),
            pk_col: String::new(),
            constraints: legacy.constraints,
            indexes: legacy.indexes,
        }));
    }

    Ok(None)
}

/// Discover sorted archive shard files (`.csv`, `.csv.gz`, `.csv.zst`) inside a backup directory.
pub fn discover_shard_files(backup_dir: &Path) -> MigratorResult<Vec<PathBuf>> {
    if !backup_dir.is_dir() {
        return Err(MigratorError::NotFound(format!(
            "指定的备份目录不存在: {}",
            backup_dir.display()
        )));
    }
    let mut files: Vec<PathBuf> = fs::read_dir(backup_dir)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.is_file()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .map(|s| {
                        s.ends_with(".csv.gz") || s.ends_with(".csv.zst") || s.ends_with(".csv")
                    })
                    .unwrap_or(false)
        })
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(MigratorError::NotFound(format!(
            "在目录 {} 下未找到任何 .csv / .csv.gz / .csv.zst 分片备份文件！",
            backup_dir.display()
        )));
    }
    Ok(files)
}

fn open_compressed_writer(
    tmp_path: &Path,
    format: ArchiveFormat,
) -> MigratorResult<Box<dyn Write + Send>> {
    let file = File::create(tmp_path)?;
    let buffered = BufWriter::with_capacity(512 * 1024, file);
    match format {
        ArchiveFormat::Csv => Ok(Box::new(buffered)),
        ArchiveFormat::CsvGzFast => Ok(Box::new(GzEncoder::new(buffered, Compression::fast()))),
        ArchiveFormat::CsvGzStandard => {
            Ok(Box::new(GzEncoder::new(buffered, Compression::default())))
        }
        ArchiveFormat::CsvZst => {
            let enc = zstd::stream::write::Encoder::new(buffered, 3)?.auto_finish();
            Ok(Box::new(enc))
        }
    }
}

fn open_compressed_reader(path: &Path) -> MigratorResult<Box<dyn Read + Send>> {
    let file = File::open(path)?;
    let buffered = BufReader::with_capacity(512 * 1024, file);
    let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if fname.ends_with(".gz") {
        Ok(Box::new(GzDecoder::new(buffered)))
    } else if fname.ends_with(".zst") {
        let dec = zstd::stream::read::Decoder::new(buffered)?;
        Ok(Box::new(dec))
    } else {
        Ok(Box::new(buffered))
    }
}

/// Write raw CSV byte chunks from Tier 2 `COPY TO STDOUT` into an atomic `.part` archive file.
pub async fn write_raw_bytes_to_archive(
    mut rx: mpsc::Receiver<bytes::Bytes>,
    final_path: PathBuf,
    format: ArchiveFormat,
    counters: Arc<LiveShardCounters>,
    cancel_token: CancellationToken,
) -> MigratorResult<(u64, u64, u64)> {
    let tmp_path = PathBuf::from(format!("{}.part", final_path.display()));
    let tmp_for_task = tmp_path.clone();
    let final_for_task = final_path.clone();

    let res = tokio::task::spawn_blocking(move || -> MigratorResult<(u64, u64, u64)> {
        let mut writer = open_compressed_writer(&tmp_for_task, format)?;
        let mut row_counter = CsvRowCounter::new();
        let mut uncompressed_bytes = 0u64;

        while let Some(chunk) = rx.blocking_recv() {
            if cancel_token.is_cancelled() {
                drop(writer);
                let _ = fs::remove_file(&tmp_for_task);
                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            }
            writer.write_all(&chunk)?;
            let added_rows = row_counter.feed(&chunk);
            let added_bytes = chunk.len() as u64;
            uncompressed_bytes += added_bytes;
            counters.add(added_rows, added_bytes);
        }

        if cancel_token.is_cancelled() {
            drop(writer);
            let _ = fs::remove_file(&tmp_for_task);
            return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
        }

        writer.flush()?;
        drop(writer);
        fs::rename(&tmp_for_task, &final_for_task)?;
        let disk_size = fs::metadata(&final_for_task)?.len();
        Ok((row_counter.total_rows(), uncompressed_bytes, disk_size))
    })
    .await
    .map_err(|e| MigratorError::Internal(format!("备份落盘线程异常: {e}")))?;

    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

/// Stream an archive file (`.csv`, `.csv.gz`, `.csv.zst`) as raw CSV `Bytes` chunks into Tier 2 `COPY FROM STDIN`.
pub async fn stream_archive_to_raw_bytes(
    file_path: PathBuf,
    chunk_bytes: usize,
    tx: mpsc::Sender<bytes::Bytes>,
    counters: Arc<LiveShardCounters>,
    cancel_token: CancellationToken,
) -> MigratorResult<(u64, u64)> {
    tokio::task::spawn_blocking(move || -> MigratorResult<(u64, u64)> {
        let mut reader = open_compressed_reader(&file_path)?;
        let mut buf = vec![0u8; chunk_bytes.max(64 * 1024)];
        let mut row_counter = CsvRowCounter::new();
        let mut total_bytes = 0u64;

        loop {
            if cancel_token.is_cancelled() {
                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            }
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let added_rows = row_counter.feed(&buf[..n]);
            total_bytes += n as u64;
            counters.add(added_rows, n as u64);
            let chunk = bytes::Bytes::copy_from_slice(&buf[..n]);
            if tx.blocking_send(chunk).is_err() {
                if cancel_token.is_cancelled() {
                    return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                }
                break;
            }
        }
        Ok((row_counter.total_rows(), total_bytes))
    })
    .await
    .map_err(|e| MigratorError::Internal(format!("还原读盘线程异常: {e}")))?
}

/// Write Tier 3 `CanonicalBatch`es (from any heterogeneous source DB like MySQL/SQLite) into an atomic `.part` CSV archive!
pub async fn write_batches_to_archive(
    mut reader: Box<dyn migrator_spi::ShardBatchReader>,
    final_path: PathBuf,
    format: ArchiveFormat,
    counters: Arc<LiveShardCounters>,
    cancel_token: CancellationToken,
) -> MigratorResult<(u64, u64, u64)> {
    let tmp_path = PathBuf::from(format!("{}.part", final_path.display()));
    let (tx, mut rx) = mpsc::channel::<CanonicalBatch>(4);
    let r_cancel = cancel_token.clone();

    let producer = tokio::spawn(async move {
        let mut res = Ok(());
        loop {
            if r_cancel.is_cancelled() {
                res = Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                break;
            }
            match reader.next_batch().await {
                Ok(Some(batch)) => {
                    if !batch.is_empty() && tx.send(batch).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    res = Err(e);
                    break;
                }
            }
        }
        let _ = reader.close().await;
        res
    });

    let tmp_for_task = tmp_path.clone();
    let final_for_task = final_path.clone();
    let w_cancel = cancel_token.clone();

    let writer_res = tokio::task::spawn_blocking(move || -> MigratorResult<(u64, u64, u64)> {
        let inner_writer = open_compressed_writer(&tmp_for_task, format)?;
        let mut csv_wtr = csv::WriterBuilder::new()
            .has_headers(false)
            .from_writer(inner_writer);
        let mut total_rows = 0u64;
        let mut total_bytes = 0u64;

        while let Some(batch) = rx.blocking_recv() {
            if w_cancel.is_cancelled() {
                drop(csv_wtr);
                let _ = fs::remove_file(&tmp_for_task);
                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            }
            let b_rows = batch.row_count as u64;
            let b_bytes = batch.estimated_bytes as u64;
            for row in batch.row_iter() {
                let record: Vec<String> = row
                    .into_iter()
                    .map(|c| c.to_csv_string().unwrap_or_default())
                    .collect();
                csv_wtr
                    .write_record(&record)
                    .map_err(|e| MigratorError::Io(std::io::Error::other(e.to_string())))?;
            }
            total_rows += b_rows;
            total_bytes += b_bytes;
            counters.add(b_rows, b_bytes);
        }

        if w_cancel.is_cancelled() {
            drop(csv_wtr);
            let _ = fs::remove_file(&tmp_for_task);
            return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
        }
        csv_wtr.flush()?;
        drop(csv_wtr);
        fs::rename(&tmp_for_task, &final_for_task)?;
        let disk_size = fs::metadata(&final_for_task)?.len();
        Ok((total_rows, total_bytes, disk_size))
    })
    .await
    .map_err(|e| MigratorError::Internal(format!("异构备份写盘异常: {e}")))?;

    let prod_res = producer
        .await
        .map_err(|e| MigratorError::Internal(format!("异构备份读端异常: {e}")))?;

    if let Err(e) = prod_res {
        let _ = fs::remove_file(&tmp_path);
        let _ = fs::remove_file(&final_path);
        return Err(e);
    }
    writer_res
}

/// Read a CSV/Gzip/Zstd archive shard file into Tier 3 `CanonicalBatch`es (so ANY DB like MySQL/SQLite can restore!).
pub async fn restore_archive_via_batches(
    file_path: PathBuf,
    columns: Vec<ColumnMetadata>,
    source_dialect: DbKind,
    batch_size: usize,
    mut writer: Box<dyn migrator_spi::ShardBatchWriter>,
    counters: Arc<LiveShardCounters>,
    cancel_token: CancellationToken,
) -> MigratorResult<(u64, u64)> {
    let schema = Arc::new(BatchSchema {
        columns: columns
            .iter()
            .map(|c| BatchColumnSpec {
                name: c.column_name.clone(),
                canonical_type: c
                    .canonical_type
                    .clone()
                    .unwrap_or_else(|| parse_source_type(source_dialect, &c.data_type)),
            })
            .collect(),
    });
    let schema_for_reader = Arc::clone(&schema);
    let (tx, mut rx) = mpsc::channel::<CanonicalBatch>(4);
    let r_cancel = cancel_token.clone();

    let producer = tokio::task::spawn_blocking(move || -> MigratorResult<()> {
        let reader = open_compressed_reader(&file_path)?;
        let mut csv_rdr = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .from_reader(reader);

        let mut rows_buf: Vec<Vec<CellValue>> = Vec::with_capacity(batch_size.max(256));
        for rec_res in csv_rdr.records() {
            if r_cancel.is_cancelled() {
                return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            }
            let rec =
                rec_res.map_err(|e| MigratorError::Io(std::io::Error::other(e.to_string())))?;
            let mut row = Vec::with_capacity(schema_for_reader.columns.len());
            for (idx, spec) in schema_for_reader.columns.iter().enumerate() {
                let raw = rec.get(idx).unwrap_or("");
                row.push(parse_csv_cell(raw, &spec.canonical_type));
            }
            rows_buf.push(row);
            if rows_buf.len() >= batch_size.max(256) {
                let batch = CanonicalBatch::from_rows(
                    Arc::clone(&schema_for_reader),
                    std::mem::take(&mut rows_buf),
                );
                if tx.blocking_send(batch).is_err() {
                    break;
                }
            }
        }
        if !rows_buf.is_empty() {
            let batch = CanonicalBatch::from_rows(schema_for_reader, rows_buf);
            let _ = tx.blocking_send(batch);
        }
        Ok(())
    });

    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    let mut write_err: Option<MigratorError> = None;

    while let Some(batch) = rx.recv().await {
        if cancel_token.is_cancelled() {
            write_err = Some(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            break;
        }
        let br = batch.row_count as u64;
        let bb = batch.estimated_bytes as u64;
        match writer.write_batch(batch).await {
            Ok(_) => {
                total_rows += br;
                total_bytes += bb;
                counters.add(br, bb);
            }
            Err(e) => {
                write_err = Some(e);
                break;
            }
        }
    }

    drop(rx);
    let prod_res = producer
        .await
        .map_err(|e| MigratorError::Internal(format!("归档读取异常: {e}")))?;

    if let Some(e) = write_err {
        let _ = writer.rollback().await;
        return Err(e);
    }
    if let Err(e) = prod_res {
        let _ = writer.rollback().await;
        return Err(e);
    }

    writer.commit().await?;
    Ok((total_rows, total_bytes))
}

fn parse_csv_cell(raw: &str, ct: &CanonicalType) -> CellValue {
    if raw.is_empty() {
        return match ct {
            CanonicalType::Varchar { .. } | CanonicalType::Char { .. } | CanonicalType::Text => {
                CellValue::Null
            }
            _ => CellValue::Null,
        };
    }
    match ct {
        CanonicalType::Boolean => match raw.to_lowercase().as_str() {
            "t" | "true" | "1" => CellValue::Bool(true),
            "f" | "false" | "0" => CellValue::Bool(false),
            _ => CellValue::Text(raw.to_string()),
        },
        CanonicalType::Int8
        | CanonicalType::Int16
        | CanonicalType::Int32
        | CanonicalType::Int64 => raw
            .parse::<i64>()
            .map(CellValue::Int64)
            .unwrap_or_else(|_| CellValue::Text(raw.to_string())),
        CanonicalType::UInt8
        | CanonicalType::UInt16
        | CanonicalType::UInt32
        | CanonicalType::UInt64 => raw
            .parse::<u64>()
            .map(CellValue::UInt64)
            .unwrap_or_else(|_| CellValue::Text(raw.to_string())),
        CanonicalType::Float32 | CanonicalType::Float64 => raw
            .parse::<f64>()
            .map(CellValue::Float64)
            .unwrap_or_else(|_| CellValue::Text(raw.to_string())),
        CanonicalType::Decimal { .. } => CellValue::Decimal(raw.to_string()),
        CanonicalType::Date => CellValue::Date(raw.to_string()),
        CanonicalType::Time { .. } => CellValue::Time(raw.to_string()),
        CanonicalType::Timestamp { .. } => CellValue::Timestamp(raw.to_string()),
        CanonicalType::Json { .. } => CellValue::Json(raw.to_string()),
        CanonicalType::Uuid => CellValue::Uuid(raw.to_string()),
        CanonicalType::Binary { .. } | CanonicalType::Varbinary { .. } | CanonicalType::Blob => {
            if let Some(hex_str) = raw.strip_prefix("\\x") {
                if let Ok(bytes) = decode_hex(hex_str) {
                    return CellValue::Bytes(bytes);
                }
            }
            CellValue::Bytes(raw.as_bytes().to_vec())
        }
        _ => CellValue::Text(raw.to_string()),
    }
}

fn decode_hex(s: &str) -> Result<Vec<u8>, ()> {
    if !s.len().is_multiple_of(2) {
        return Err(());
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for i in (0..bytes.len()).step_by(2) {
        let hi = (bytes[i] as char).to_digit(16).ok_or(())?;
        let lo = (bytes[i + 1] as char).to_digit(16).ok_or(())?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_validate_local_dir_blocks_path_traversal() {
        assert!(validate_local_dir("").is_err());
        assert!(validate_local_dir("/tmp/../etc").is_err());
        assert!(validate_local_dir("backups\\..\\secret").is_err());
        assert!(validate_local_dir("/tmp/backups").is_ok());
    }

    #[tokio::test]
    async fn test_zstd_and_gzip_archive_roundtrip() {
        let dir = TempDir::new().unwrap();
        for fmt in [
            ArchiveFormat::Csv,
            ArchiveFormat::CsvGzFast,
            ArchiveFormat::CsvZst,
        ] {
            let path = dir.path().join(format!("shard_00001{}", fmt.extension()));
            let (tx, rx) = mpsc::channel(4);
            let counters = Arc::new(LiveShardCounters::default());
            let cancel = CancellationToken::new();

            let payload = b"1,\"hello\nworld\",123.45\n2,\"bank,txn\",678.90\n";
            tx.send(bytes::Bytes::from_static(payload)).await.unwrap();
            drop(tx);

            let (rows, uncomp, disk) =
                write_raw_bytes_to_archive(rx, path.clone(), fmt, counters, cancel.clone())
                    .await
                    .unwrap();
            assert_eq!(rows, 2);
            assert_eq!(uncomp, payload.len() as u64);
            assert!(disk > 0);
            assert!(path.is_file());

            let (r_tx, mut r_rx) = mpsc::channel(4);
            let r_counters = Arc::new(LiveShardCounters::default());
            let read_handle = tokio::spawn(stream_archive_to_raw_bytes(
                path,
                64 * 1024,
                r_tx,
                r_counters,
                cancel,
            ));
            let mut collected = Vec::new();
            while let Some(c) = r_rx.recv().await {
                collected.extend_from_slice(&c);
            }
            let (r_rows, r_bytes) = read_handle.await.unwrap().unwrap();
            assert_eq!(r_rows, 2);
            assert_eq!(r_bytes, payload.len() as u64);
            assert_eq!(collected, payload);
        }
    }
}
