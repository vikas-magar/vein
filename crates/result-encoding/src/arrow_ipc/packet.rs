use arrow::array::RecordBatch;
use arrow::ipc::writer::StreamWriter;
use common::{Result, VeinError};

use super::buffer::LimitedBuffer;

pub(super) fn encode_batch(batch: &RecordBatch, limit: usize) -> Result<Option<Vec<u8>>> {
    let mut output = LimitedBuffer::new(limit);
    let encoded = (|| -> arrow::error::Result<()> {
        let mut writer = StreamWriter::try_new(&mut output, batch.schema().as_ref())?;
        writer.write(batch)?;
        writer.finish()
    })();
    if output.exceeded() { return Ok(None); }
    encoded.map_err(|error| VeinError::internal(format!("encode Arrow IPC result packet: {error}")))?;
    Ok(Some(output.into_bytes()))
}
