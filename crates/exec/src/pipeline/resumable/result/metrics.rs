use super::{ResultConsumer, accounting::Footprint, core::Core};
use crate::pipeline::DataChunkView;
use common::Result;

/// Buffer-owned credit and retained-footprint observations; these exclude client-held batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResultBufferMetrics {
    /// Capacity reserved by producers that have not prepared output yet.
    pub reserved_bytes: usize,
    /// Unique array footprints plus per-view metadata for pending and queued output.
    pub retained_bytes: usize,
    /// Prepared batches still owned by their producers.
    pub pending_batches: usize,
    /// Published batches awaiting fetch, including ordered read-ahead.
    pub queued_batches: usize,
    /// Distinct retained ArrayRef identities, shared across all pending/queued entries.
    pub retained_arrays: usize,
}

/// Standalone retained estimate used by the per-batch admission limit.
/// Shared arrays across distinct batches are deduplicated after admission.
pub fn result_batch_footprint(view: &DataChunkView) -> Result<usize> { Ok(Footprint::measure(view)?.total) }

impl Core {
    /// Updates query telemetry from the buffer's current ownership state.
    /// The gauge update is atomic and occurs while state changes are excluded.
    pub(super) fn record_buffer_snapshot(&self) -> ResultBufferMetrics {
        let state = self.lock();
        let metrics = ResultBufferMetrics {
            reserved_bytes: state.reserved,
            retained_bytes: state.retained,
            pending_batches: state.pending,
            queued_batches: state.queued,
            retained_arrays: state.arrays.len(),
        };
        if let Some(scope) = self.query.get() {
            scope.telemetry().record_result_buffer_snapshot(metrics);
        }
        metrics
    }
}

impl ResultConsumer {
    /// Captures bounded counters without reading or logging column values.
    pub fn metrics(&self) -> ResultBufferMetrics {
        let metrics = self.core.record_buffer_snapshot();
        if let Some(scope) = self.core.query.get() {
            tracing::debug!(target: "vein.audit", event = "resumable_result_buffer_snapshot",
                query_id = %scope.query_id(), reserved_bytes = metrics.reserved_bytes,
                retained_bytes = metrics.retained_bytes, pending_batches = metrics.pending_batches,
                queued_batches = metrics.queued_batches, retained_arrays = metrics.retained_arrays,
                "result buffer ownership snapshot");
        }
        metrics
    }
}
