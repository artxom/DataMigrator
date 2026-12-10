//! Adaptive 4-Tier Data Plane:
//! - Exact CSV quoted-newline row counter (fixing v5.0's `\n` overcounting bug).
//! - TransferPlanner choosing Tier 1 (Same-Instance SQL), Tier 2 (Zero-Parse Wire Pipe),
//!   or Tier 3 (Heterogeneous CanonicalBatch Pipe with vectorized transforms).
//! - Bounded-memory async backpressure streaming helpers.

use migrator_model::{
    CanonicalBatch, CellValue, ColumnTransform, DbKind, MigratorError, MigratorResult,
    ResolvedConnectionConfig, TuningParams,
};
use migrator_spi::{DatabaseConnector, NativeCancelHandle, TransferMetrics};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Selected execution tier for a synchronization job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferTier {
    /// Tier 1: Same-instance server-side `INSERT INTO ... SELECT` (zero local traffic).
    Tier1ServerSideSql,
    /// Tier 2: Wire-compatible zero-parse byte stream (e.g., DWS <-> PG raw COPY).
    Tier2ZeroParseWirePipe,
    /// Tier 3: Heterogeneous typed columnar batch pipeline (any DB <-> any DB + transforms).
    Tier3HeterogeneousBatch,
}

impl TransferTier {
    pub fn display_label(&self) -> &'static str {
        match self {
            Self::Tier1ServerSideSql => "Tier 1: 服务端内直传 (INSERT INTO ... SELECT)",
            Self::Tier2ZeroParseWirePipe => "Tier 2: 同协议零解析内存直通管道 (COPY Bytes)",
            Self::Tier3HeterogeneousBatch => "Tier 3: 异构列式有界管道 (CanonicalBatch)",
        }
    }
}

/// Automatically negotiate the highest-throughput safe data transfer tier.
pub fn plan_transfer_tier(
    src_cfg: &ResolvedConnectionConfig,
    tgt_cfg: &ResolvedConnectionConfig,
    src_conn: &dyn DatabaseConnector,
    tgt_conn: &dyn DatabaseConnector,
    tuning: &TuningParams,
    has_row_transforms: bool,
) -> TransferTier {
    let src_caps = src_conn.capabilities();
    let tgt_caps = tgt_conn.capabilities();

    if !has_row_transforms
        && tuning.prefer_server_side_sql
        && src_cfg.is_same_instance(tgt_cfg)
        && src_caps.supports_server_side_insert_select
        && src_conn.raw_wire_copy().is_some()
    {
        return TransferTier::Tier1ServerSideSql;
    }

    if !has_row_transforms
        && src_caps.wire_family.is_some()
        && src_caps.wire_family == tgt_caps.wire_family
        && src_conn.raw_wire_copy().is_some()
        && tgt_conn.raw_wire_copy().is_some()
    {
        return TransferTier::Tier2ZeroParseWirePipe;
    }

    TransferTier::Tier3HeterogeneousBatch
}

/// Stateful RFC-4180 CSV row counter that accurately ignores newlines inside quoted strings!
#[derive(Debug, Default, Clone)]
pub struct CsvRowCounter {
    in_quotes: bool,
    total_rows: u64,
}

impl CsvRowCounter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, chunk: &[u8]) -> u64 {
        let mut added = 0u64;
        for &b in chunk {
            if b == b'"' {
                self.in_quotes = !self.in_quotes;
            } else if b == b'\n' && !self.in_quotes {
                added += 1;
            }
        }
        self.total_rows += added;
        added
    }

    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }
}

/// Shared lock-free telemetry counters updated on every chunk/batch.
#[derive(Debug, Default)]
pub struct LiveShardCounters {
    pub rows: AtomicU64,
    pub bytes: AtomicU64,
}

impl LiveShardCounters {
    pub fn add(&self, rows: u64, bytes: u64) {
        self.rows.fetch_add(rows, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.rows.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

/// Apply vectorized per-column transforms (masking, hashing, NUL-byte sanitization) in-place.
pub fn apply_batch_transforms(
    batch: &mut CanonicalBatch,
    transforms: &[ColumnTransform],
    strip_nul_for_pg: bool,
) {
    for (col_idx, col_vec) in batch.columns.iter_mut().enumerate() {
        let tf = transforms
            .get(col_idx)
            .cloned()
            .unwrap_or(ColumnTransform::None);
        let need_tf = !matches!(tf, ColumnTransform::None);
        if !need_tf && !strip_nul_for_pg {
            continue;
        }
        for cell in col_vec.iter_mut() {
            if strip_nul_for_pg {
                if let CellValue::Text(ref mut s) = cell {
                    if s.contains('\0') {
                        *s = s.replace('\0', "");
                    }
                }
            }
            if need_tf {
                tf.apply(cell);
            }
        }
    }
}

/// Execute a Tier 3 Heterogeneous `CanonicalBatch` pipeline between any two `DatabaseConnector`s
/// with bounded memory backpressure and instant cancellation propagation.
#[allow(clippy::too_many_arguments)]
pub async fn run_tier3_batch_shard(
    mut reader: Box<dyn migrator_spi::ShardBatchReader>,
    mut writer: Box<dyn migrator_spi::ShardBatchWriter>,
    transforms: Vec<ColumnTransform>,
    target_db_kind: DbKind,
    strip_nul_bytes: bool,
    max_inflight_batches: usize,
    counters: Arc<LiveShardCounters>,
    cancel_token: CancellationToken,
    register_cancel: Arc<dyn Fn(Arc<dyn NativeCancelHandle>) + Send + Sync>,
) -> MigratorResult<TransferMetrics> {
    if let Some(h) = reader.cancel_handle() {
        register_cancel(h);
    }
    if let Some(h) = writer.cancel_handle() {
        register_cancel(h);
    }

    let (tx, mut rx) = mpsc::channel::<CanonicalBatch>(max_inflight_batches.max(2));
    let reader_cancel = cancel_token.clone();
    let strip_nul = strip_nul_bytes && target_db_kind.is_pg_wire_family();

    let reader_task = tokio::spawn(async move {
        let mut read_res: MigratorResult<()> = Ok(());
        loop {
            if reader_cancel.is_cancelled() {
                read_res = Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                break;
            }
            match tokio::select! {
                _ = reader_cancel.cancelled() => Err(MigratorError::ForceAborted("用户触发了立即强行中止".into())),
                batch = reader.next_batch() => batch,
            } {
                Ok(Some(mut batch)) => {
                    if batch.is_empty() {
                        continue;
                    }
                    apply_batch_transforms(&mut batch, &transforms, strip_nul);
                    tokio::select! {
                        _ = reader_cancel.cancelled() => {
                            read_res = Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                            break;
                        }
                        sent = tx.send(batch) => {
                            if sent.is_err() {
                                // Writer closed early due to error or abort
                                break;
                            }
                        }
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    read_res = Err(e);
                    break;
                }
            }
        }
        let _ = reader.close().await;
        read_res
    });

    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    let mut writer_err: Option<MigratorError> = None;

    loop {
        if cancel_token.is_cancelled() {
            writer_err = Some(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
            break;
        }
        let next = tokio::select! {
            _ = cancel_token.cancelled() => {
                writer_err = Some(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
                break;
            }
            item = rx.recv() => item,
        };
        match next {
            Some(batch) => {
                let b_rows = batch.row_count as u64;
                let b_bytes = batch.estimated_bytes as u64;
                match writer.write_batch(batch).await {
                    Ok(m) => {
                        let r = if m.rows > 0 { m.rows } else { b_rows };
                        let by = if m.bytes > 0 { m.bytes } else { b_bytes };
                        total_rows += r;
                        total_bytes += by;
                        counters.add(r, by);
                    }
                    Err(e) => {
                        writer_err = Some(e);
                        break;
                    }
                }
            }
            None => break,
        }
    }

    drop(rx);
    let reader_res = match reader_task.await {
        Ok(r) => r,
        Err(join_err) => Err(MigratorError::Internal(format!(
            "源端读任务异常退出: {join_err}"
        ))),
    };

    if let Some(err) = writer_err {
        let _ = writer.rollback().await;
        return Err(err);
    }
    if let Err(err) = reader_res {
        let _ = writer.rollback().await;
        return Err(err);
    }
    if cancel_token.is_cancelled() {
        let _ = writer.rollback().await;
        return Err(MigratorError::ForceAborted("用户触发了立即强行中止".into()));
    }

    let commit_metrics = writer.commit().await?;
    Ok(TransferMetrics {
        rows: total_rows.max(commit_metrics.rows),
        bytes: total_bytes.max(commit_metrics.bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_model::{BatchColumnSpec, BatchSchema, CanonicalType};
    use proptest::prelude::*;

    #[test]
    fn test_csv_row_counter_handles_quoted_multiline_fields_and_escaped_quotes() {
        let data =
            b"1,\"hello\nworld\",100.50\n2,\"he said \"\"hi\nthere\"\"\",200.00\n3,plain,300\n";
        let mut c = CsvRowCounter::new();
        // Feed byte-by-byte to prove state machine works across arbitrary chunk splits
        for b in data.chunks(3) {
            c.feed(b);
        }
        assert_eq!(c.total_rows(), 3);
    }

    #[test]
    fn test_banking_transforms_and_nul_strip() {
        let schema = Arc::new(BatchSchema {
            columns: vec![
                BatchColumnSpec {
                    name: "phone".into(),
                    canonical_type: CanonicalType::Varchar {
                        length: Some(32),
                        byte_semantics: false,
                    },
                },
                BatchColumnSpec {
                    name: "note".into(),
                    canonical_type: CanonicalType::Text,
                },
            ],
        });
        let mut batch = CanonicalBatch::from_rows(
            schema,
            vec![vec![
                CellValue::Text("13812345678".into()),
                CellValue::Text("abc\0def".into()),
            ]],
        );
        apply_batch_transforms(
            &mut batch,
            &[ColumnTransform::MaskPhone, ColumnTransform::None],
            true,
        );
        assert_eq!(batch.columns[0][0], CellValue::Text("138****5678".into()));
        assert_eq!(batch.columns[1][0], CellValue::Text("abcdef".into()));
    }

    proptest! {
        #[test]
        fn prop_csv_counter_chunk_invariance(rows in prop::collection::vec("[a-zA-Z0-9 \n]{0,20}", 0..30)) {
            let mut buf = Vec::new();
            for r in &rows {
                buf.push(b'"');
                buf.extend_from_slice(r.as_bytes());
                buf.push(b'"');
                buf.push(b'\n');
            }
            let mut full = CsvRowCounter::new();
            full.feed(&buf);
            prop_assert_eq!(full.total_rows(), rows.len() as u64);

            let mut chunked = CsvRowCounter::new();
            for c in buf.chunks(5) {
                chunked.feed(c);
            }
            prop_assert_eq!(chunked.total_rows(), rows.len() as u64);
        }
    }
}
