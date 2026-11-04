//! Bounded JSON Lines output over retained Arrow source arrays.

mod encode;
#[cfg(test)]
mod tests;

use std::io::Write;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use common::time::Instant;
use common::{Result, VeinError};
use exec::pipeline::DataChunkView;

const FLUSH_BYTES: usize = 64 * 1024;

/// Writes schema-tagged JSON rows without creating intermediate row batches.
pub struct JsonLinesWriter<W: Write> {
    output: W,
    input_schema: Option<SchemaRef>,
    keys: Vec<Vec<u8>>,
    buffer: Vec<u8>,
    metrics: encode::EncodingMetrics,
    summary_emitted: bool,
}

impl<W: Write> JsonLinesWriter<W> {
    /// Creates a writer. Call [`begin_result`](Self::begin_result) to preserve
    /// the schema even when the result contains no batches.
    pub fn new(output: W) -> Self {
        Self {
            output,
            input_schema: None,
            keys: Vec::new(),
            buffer: Vec::new(),
            metrics: encode::EncodingMetrics::default(),
            summary_emitted: false,
        }
    }

    /// Emits the schema header before rows, including for an empty result.
    pub fn begin_result(&mut self, schema: &SchemaRef) -> Result<()> {
        self.ensure_schema(schema)
    }

    /// Encodes one view. JSON scalar bytes are necessarily produced, but source
    /// Arrow arrays and sparse mappings are read directly without gathering.
    pub fn write_view_batch(&mut self, view: &DataChunkView) -> Result<()> {
        let schema = view.schema()
            .ok_or_else(|| VeinError::internal("result view is missing its schema"))?;
        self.ensure_schema(schema)?;
        let metrics = encode::write_view(view, schema, &self.keys, &mut self.buffer, &mut self.output)?;
        self.metrics.include(metrics);
        Ok(())
    }

    /// Flushes any buffered output and the underlying writer.
    pub fn finish(&mut self) -> Result<()> {
        let started = Instant::now();
        self.output.flush()
            .map_err(|error| VeinError::internal(format!("flush JSON result output: {error}")))?;
        self.metrics.flush_ns = self.metrics.flush_ns.saturating_add(started.elapsed().as_nanos());
        if !self.summary_emitted {
            tracing::info!(target: "vein.output", event = "json_lines_output_summary",
                rows = self.metrics.rows, batches = self.metrics.batches,
                row_bytes = self.metrics.bytes, source_encoders = self.metrics.source_encoders,
                encode_us = micros(self.metrics.encode_ns),
                output_write_us = micros(self.metrics.write_ns),
                output_flush_us = micros(self.metrics.flush_ns),
                timing_scope = "row_encoding_and_sink_writes_excluding_schema_header",
                "JSON Lines output summary");
            self.summary_emitted = true;
        }
        Ok(())
    }

    fn ensure_schema(&mut self, input: &SchemaRef) -> Result<()> {
        if let Some(expected) = &self.input_schema {
            if expected.as_ref() != input.as_ref() {
                return Err(VeinError::internal("result schema changed while writing JSON Lines"));
            }
            return Ok(());
        }
        let fields = input.fields().iter().enumerate().map(|(index, field)| {
            Ok(serde_json::json!({
                "name": format!("vein_col_{index}"),
                "data_type": plan::VeinDataType::arrow_field_type_name(field)?,
                "storage_type": format!("{:?}", field.data_type()),
                "nullable": field.is_nullable(),
            }))
        }).collect::<Result<Vec<_>>>()?;
        serde_json::to_writer(&mut self.output, &serde_json::json!({"kind": "schema", "fields": fields}))
            .map_err(|error| VeinError::internal(format!("serialize JSON result schema: {error}")))?;
        self.output.write_all(b"\n")
            .map_err(|error| VeinError::internal(format!("write JSON result schema: {error}")))?;
        self.keys = (0..input.fields().len())
            .map(|index| format!("\"vein_col_{index}\":").into_bytes()).collect();
        self.input_schema = Some(Arc::clone(input));
        Ok(())
    }
}

fn micros(nanoseconds: u128) -> u64 {
    u64::try_from(nanoseconds / 1_000).unwrap_or(u64::MAX)
}
