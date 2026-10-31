use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::FileReader;
use arrow::record_batch::RecordBatch;
use common::{Result, VeinError};
use crate::pipeline::{DataChunkView, Source};
use crate::operators::source::scan::ScanCursor;
use crate::spill::SpillRun;

/// Spill replay owns one IPC reader and yields decoded views one batch at a time.
type SpillBatches = Box<
    dyn Iterator<Item = std::result::Result<RecordBatch, arrow::error::ArrowError>> + Send,
>;

pub(super) enum CheckpointInput {
    Memory { batches: Arc<[DataChunkView]>, next: usize },
    Spill { run: SpillRun, reader: Option<SpillBatches> },
}

impl CheckpointInput {
    pub(super) fn memory(batches: Arc<[DataChunkView]>) -> Self {
        Self::Memory { batches, next: 0 }
    }

    pub(super) fn spill(run: SpillRun) -> Self {
        Self::Spill { run, reader: None }
    }
}

/// Replayable source shared by legacy and resumable pipeline adapters.
pub struct IntermediateRelationSource {
    schema: SchemaRef,
    input: CheckpointInput,
}

impl IntermediateRelationSource {
    pub(super) fn new(schema: SchemaRef, input: CheckpointInput) -> Self {
        Self { schema, input }
    }

    /// Advances one batch; memory replay clones only view handles, spill replay decodes one IPC batch.
    pub(crate) fn next_view(&mut self) -> Result<Option<DataChunkView>> {
        match &mut self.input {
            CheckpointInput::Memory { batches, next } => {
                let Some(batch) = batches.get(*next) else { return Ok(None) };
                *next += 1;
                Ok(Some(batch.clone()))
            }
            CheckpointInput::Spill { run, reader } => {
                if reader.is_none() {
                    let opened = FileReader::try_new(run.open()?, None).map_err(|error| {
                        VeinError::internal(format!("open intermediate IPC relation: {error}"))
                    })?;
                    *reader = Some(Box::new(opened));
                }
                let Some(batch) = reader.as_mut().and_then(Iterator::next) else {
                    return Ok(None);
                };
                let batch = batch.map_err(|error| {
                    VeinError::internal(format!("read intermediate IPC relation: {error}"))
                })?;
                if batch.schema().as_ref() != self.schema.as_ref() {
                    return Err(VeinError::internal(
                        "intermediate IPC relation schema changed while reading",
                    ));
                }
                Ok(Some(crate::pipeline::arrow_adapter::from_record_batch(batch)?))
            }
        }
    }

    pub(crate) fn for_each_batch(
        &mut self,
        mut visit: impl FnMut(DataChunkView) -> Result<()>,
    ) -> Result<()> {
        while let Some(batch) = self.next_view()? { visit(batch)?; }
        Ok(())
    }

    pub(crate) fn batch_count_hint(&self) -> Option<usize> {
        match &self.input {
            CheckpointInput::Memory { batches, .. } => Some(batches.len()),
            CheckpointInput::Spill { .. } => None,
        }
    }

}

impl Source for IntermediateRelationSource {
    fn into_cursor(mut self: Box<Self>) -> Result<ScanCursor<'static>> {
        Ok(Box::pin(async_stream::try_stream! {
            while let Some(batch) = self.next_view()? {
                yield batch;
            }
        }))
    }
}
