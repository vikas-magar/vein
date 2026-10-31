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
}

impl<W: Write> JsonLinesWriter<W> {
    /// Creates a writer. Call [`begin_result`](Self::begin_result) to preserve
    /// the schema even when the result contains no batches.
    pub fn new(output: W) -> Self {
        Self { output, input_schema: None, keys: Vec::new(), buffer: Vec::new() }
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
        let started = Instant::now();
        let metrics = encode::write_view(view, schema, &self.keys, &mut self.buffer, &mut self.output)?;
        tracing::debug!(target: "vein.output", event = "result_json_encoded",
            rows = view.num_rows(), columns = view.num_columns(),
            source_encoders = metrics.source_encoders, gathered_payload_bytes = 0,
            encoded_bytes = metrics.bytes,
            encode_us = (started.elapsed().as_nanos().saturating_sub(metrics.write_ns) / 1_000) as u64,
            output_write_us = (metrics.write_ns / 1_000) as u64,
            "serialized retained source values with cached Arrow encoders");
        Ok(())
    }

    /// Flushes any buffered output and the underlying writer.
    pub fn finish(&mut self) -> Result<()> {
        self.output.flush()
            .map_err(|error| VeinError::internal(format!("flush JSON result output: {error}")))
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
