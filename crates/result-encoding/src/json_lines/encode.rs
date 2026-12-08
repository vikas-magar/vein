//! Arrow's JSON scalar encoders with a bounded output buffer.

use std::collections::{HashMap, hash_map::Entry};
use std::io::Write;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::json::writer::{EncoderOptions, NullableEncoder, make_encoder};
use common::time::Instant;
use common::{Result, VeinError};
use exec::pipeline::DataChunkView;

use super::FLUSH_BYTES;

#[derive(Default)]
pub(super) struct EncodingMetrics {
    pub rows: u64,
    pub batches: u64,
    pub source_encoders: u64,
    pub bytes: u64,
    pub encode_ns: u128,
    pub write_ns: u128,
    pub flush_ns: u128,
}

impl EncodingMetrics {
    pub fn include(&mut self, batch: Self) {
        self.rows = self.rows.saturating_add(batch.rows);
        self.batches = self.batches.saturating_add(batch.batches);
        self.source_encoders = self.source_encoders.saturating_add(batch.source_encoders);
        self.bytes = self.bytes.saturating_add(batch.bytes);
        self.encode_ns = self.encode_ns.saturating_add(batch.encode_ns);
        self.write_ns = self.write_ns.saturating_add(batch.write_ns);
        self.flush_ns = self.flush_ns.saturating_add(batch.flush_ns);
    }
}

pub(super) fn write_view<W: Write>(
    view: &DataChunkView,
    schema: &SchemaRef,
    keys: &[Vec<u8>],
    buffer: &mut Vec<u8>,
    output: &mut W,
) -> Result<EncodingMetrics> {
    if view.num_columns() != schema.fields().len() || keys.len() != view.num_columns() {
        return Err(VeinError::internal("JSON result view and schema widths differ"));
    }
    let started = Instant::now();
    let options = EncoderOptions::default().with_explicit_nulls(true);
    let mut metrics = EncodingMetrics::default();
    let mut encoders: Vec<HashMap<usize, NullableEncoder<'_>>> =
        (0..view.num_columns()).map(|_| HashMap::new()).collect();
    buffer.clear();
    for row in 0..view.num_rows() {
        buffer.push(b'{');
        for (column, cache) in encoders.iter_mut().enumerate() {
            if column > 0 { buffer.push(b','); }
            buffer.extend_from_slice(&keys[column]);
            let Some((array, index)) = view.resolve(column, row)? else {
                buffer.extend_from_slice(b"null");
                continue;
            };
            let identity = Arc::as_ptr(array) as *const () as usize;
            let encoder = match cache.entry(identity) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(
                    make_encoder(&schema.fields()[column], array.as_ref(), &options)?,
                ),
            };
            if encoder.is_null(index) { buffer.extend_from_slice(b"null"); } else { encoder.encode(index, buffer); }
        }
        buffer.extend_from_slice(b"}\n");
        if buffer.len() >= FLUSH_BYTES { flush(buffer, output, &mut metrics)?; }
    }
    flush(buffer, output, &mut metrics)?;
    metrics.rows = u64::try_from(view.num_rows()).unwrap_or(u64::MAX);
    metrics.batches = 1;
    metrics.source_encoders = u64::try_from(encoders.iter().map(HashMap::len).sum::<usize>())
        .unwrap_or(u64::MAX);
    metrics.encode_ns = started.elapsed().as_nanos().saturating_sub(metrics.write_ns);
    Ok(metrics)
}

fn flush<W: Write>(buffer: &mut Vec<u8>, output: &mut W, metrics: &mut EncodingMetrics) -> Result<()> {
    if buffer.is_empty() { return Ok(()); }
    let started = Instant::now();
    output.write_all(buffer)
        .map_err(|error| VeinError::internal(format!("write JSON result rows: {error}")))?;
    metrics.write_ns += started.elapsed().as_nanos();
    metrics.bytes = metrics.bytes.saturating_add(u64::try_from(buffer.len()).unwrap_or(u64::MAX));
    buffer.clear();
    Ok(())
}
