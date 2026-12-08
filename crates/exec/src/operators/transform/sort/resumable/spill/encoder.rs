use crate::memory::QueryMemoryTracker;
use crate::pipeline::{DataChunkView, MaterializationReport};
use crate::spill::{IpcRunWriter, PendingSpillRun, SpillRun, SpillWriteHandle};
use arrow::datatypes::SchemaRef;
use common::Result;

/// A run becomes visible only after its IPC footer is durably accepted.
pub(in crate::operators::transform::sort::resumable) struct RunEncoder {
    pending: PendingSpillRun,
    writer: IpcRunWriter<SpillWriteHandle>,
}

impl RunEncoder {
    pub(in crate::operators::transform::sort::resumable) fn new(schema: &SchemaRef, tracker: &QueryMemoryTracker) -> Result<Self> {
        let mut pending = tracker.spill_manager().create_run()?;
        let writer = IpcRunWriter::new(pending.writer()?, schema, "create sort spill writer")?;
        Ok(Self { pending, writer })
    }

    pub(in crate::operators::transform::sort::resumable) fn write(&mut self, view: &DataChunkView) -> Result<MaterializationReport> {
        self.writer.write_view(view, "write sort spill batch")
    }

    pub(in crate::operators::transform::sort::resumable) fn finish(self) -> Result<SpillRun> {
        self.pending.commit(self.writer.finish("finish sort spill run")?)
    }
}
