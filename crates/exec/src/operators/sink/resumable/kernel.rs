use crate::operators::sink::WriteReceipt;
use crate::pipeline::DataChunkView;
use common::Result;

/// Result produced only after a sink has finalized successfully.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SinkCompletion {
    /// Number of rows accepted by the sink.
    pub rows: u64,
    /// Storage receipt, present only after atomic commit.
    pub write_receipt: Option<WriteReceipt>,
}

/// Synchronous batch-oriented contract used by resumable terminal stages.
pub trait ResumableSinkKernel: Send + 'static {
    /// Accepts a borrowed view; kernels must not retain its handles after return.
    /// Format-specific writers may materialize at their storage boundary.
    fn push_view(&mut self, view: &DataChunkView) -> Result<()>;
    /// Finalizes once after EOF and returns the completed sink outcome.
    fn finish(&mut self) -> Result<SinkCompletion>;
}

impl<K: ResumableSinkKernel + ?Sized> ResumableSinkKernel for Box<K> {
    fn push_view(&mut self, view: &DataChunkView) -> Result<()> { (**self).push_view(view) }
    fn finish(&mut self) -> Result<SinkCompletion> { (**self).finish() }
}
