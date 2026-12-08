//! Bounded Arrow IPC packets over reference-backed query views.

mod buffer;
mod packet;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use common::time::Instant;
use common::{Result, VeinError};
use exec::pipeline::{DataChunkView, MaterializationReport};

use packet::encode_batch;

/// One independently decodable IPC stream packet.
#[derive(Debug)]
pub struct ArrowIpcPacket {
    /// Serialized Arrow IPC stream bytes for this packet.
    pub bytes: Vec<u8>,
    /// Rows carried in this packet.
    pub rows: usize,
    /// View conversion and IPC serialization time for this bounded packet.
    pub encode_ns: u64,
    /// Gather work summed across sizing retries; this is not peak live memory.
    pub materialization: MaterializationReport,
}

/// Pull cursor that slices views before crossing the Arrow RecordBatch boundary.
pub struct ArrowIpcCursor {
    view: Option<DataChunkView>,
    schema: SchemaRef,
    limit: usize,
    offset: usize,
    rows_hint: Option<usize>,
    empty_pending: bool,
}

impl ArrowIpcCursor {
    /// Retains a reference-backed view and encodes bounded row slices. Cloning
    /// the view copies only row-map metadata and Arrow references, never payloads.
    pub fn from_view(view: &DataChunkView, schema: SchemaRef, limit: usize) -> Result<Self> {
        validate_limit(limit)?;
        view.validate_schema(&schema)?;
        Ok(Self {
            view: Some(view.clone()),
            schema,
            limit,
            offset: 0,
            rows_hint: None,
            empty_pending: view.num_rows() == 0,
        })
    }

    /// Creates a cursor that emits exactly one schema-bearing empty packet.
    pub fn empty(schema: SchemaRef, limit: usize) -> Result<Self> {
        validate_limit(limit)?;
        Ok(Self { view: None, schema, limit, offset: 0, rows_hint: None, empty_pending: true })
    }

    /// Returns the next packet, or `None` once the view has been completely encoded.
    pub fn next_packet(&mut self) -> Result<Option<ArrowIpcPacket>> {
        if self.empty_pending {
            let started = Instant::now();
            self.empty_pending = false;
            let batch = arrow::array::RecordBatch::new_empty(Arc::clone(&self.schema));
            let bytes = encode_batch(&batch, self.limit)?.ok_or_else(|| {
                VeinError::unsupported("empty result schema exceeds the IPC packet limit", None)
            })?;
            return Ok(Some(ArrowIpcPacket {
                bytes,
                rows: 0,
                encode_ns: elapsed_ns(started),
                materialization: MaterializationReport::default(),
            }));
        }
        let Some(view) = self.view.as_ref() else { return Ok(None); };
        if self.offset >= view.num_rows() { return Ok(None); }
        let (packet, next_offset, rows_hint) = encode_next_view_slice(
            view, &self.schema, self.limit, self.offset, self.rows_hint,
        )?;
        self.offset = next_offset;
        self.rows_hint = rows_hint;
        Ok(Some(packet))
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn validate_limit(limit: usize) -> Result<()> {
    if limit == 0 { Err(VeinError::internal("IPC packet limit must be positive")) } else { Ok(()) }
}

fn encode_next_view_slice(
    view: &DataChunkView,
    schema: &SchemaRef,
    limit: usize,
    offset: usize,
    rows_hint: Option<usize>,
) -> Result<(ArrowIpcPacket, usize, Option<usize>)> {
    let started = Instant::now();
    let remaining = view.num_rows() - offset;
    let estimate = rows_hint.unwrap_or_else(|| limit.saturating_sub(1024).div_ceil(8).max(1));
    let mut rows = remaining.min(8192).min(estimate.max(1));
    let mut report = MaterializationReport::default();
    loop {
        let slice = view.slice_rows(offset, rows)?;
        let (batch, attempt) = exec::pipeline::arrow_adapter::to_record_batch_with_report(
            &slice, Arc::clone(schema),
        )?;
        accumulate(&mut report, attempt);
        match encode_batch(&batch, limit)? {
            Some(bytes) => {
                let next_hint = rows.saturating_mul(limit.saturating_sub(1024)) / bytes.len().max(1);
                let packet = ArrowIpcPacket { bytes, rows, encode_ns: elapsed_ns(started), materialization: report };
                return Ok((packet, offset + rows, Some(next_hint)));
            }
            None if rows > 1 => rows /= 2,
            None => return Err(VeinError::unsupported(
                format!("a result row or its schema exceeds the {limit}-byte IPC packet limit"), None)),
        }
    }
}

fn accumulate(total: &mut MaterializationReport, part: MaterializationReport) {
    total.shared_columns = total.shared_columns.saturating_add(part.shared_columns);
    total.gathered_columns = total.gathered_columns.saturating_add(part.gathered_columns);
    total.empty_columns = total.empty_columns.saturating_add(part.empty_columns);
    total.gathered_output_buffer_bytes = total.gathered_output_buffer_bytes
        .saturating_add(part.gathered_output_buffer_bytes);
}
