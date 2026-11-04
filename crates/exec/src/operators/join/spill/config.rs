use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use std::num::NonZeroUsize;

const DEFAULT_ROWS_PER_STEP: usize = 256;
const MAX_BATCH_BYTES: usize = 64 * 1024;
const MEMORY_BUDGET_DIVISOR: usize = 64;

/// Bounds join spill routing work and serialized IPC batch rows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct JoinSpillExecutionConfig {
    rows_per_step: NonZeroUsize,
}

impl JoinSpillExecutionConfig {
    pub(crate) const fn new(rows_per_step: NonZeroUsize) -> Self {
        Self { rows_per_step }
    }

    pub(crate) const fn rows_per_step(self) -> NonZeroUsize {
        self.rows_per_step
    }

    /// Bounds decoded IPC batches by a small share of the query memory budget.
    pub(crate) fn rows_per_batch(
        self,
        view: &DataChunkView,
        tracker: &QueryMemoryTracker,
    ) -> common::Result<usize> {
        let rows = view.num_rows().max(1);
        let bytes = view.source_array_memory_sizes()?.into_iter()
            .fold(0usize, |total, (_, size)| total.saturating_add(size));
        let bytes_per_row = bytes.div_ceil(rows).max(1);
        let byte_budget = (tracker.limit() / MEMORY_BUDGET_DIVISOR)
            .clamp(1, MAX_BATCH_BYTES);
        Ok((byte_budget / bytes_per_row).max(1).min(self.rows_per_step.get()))
    }
}

impl Default for JoinSpillExecutionConfig {
    fn default() -> Self {
        let rows_per_step = NonZeroUsize::new(DEFAULT_ROWS_PER_STEP)
            .unwrap_or(NonZeroUsize::MIN);
        Self::new(rows_per_step)
    }
}
