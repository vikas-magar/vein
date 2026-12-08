use std::num::NonZeroUsize;

/// Bounds CPU work and output retention for each resumable sort step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SortExecutionConfig {
    work_quantum: NonZeroUsize,
    output_batch_rows: NonZeroUsize,
}

impl SortExecutionConfig {
    /// Creates a sort policy with nonzero work and output bounds.
    pub const fn new(work_quantum: NonZeroUsize, output_batch_rows: NonZeroUsize) -> Self {
        Self { work_quantum, output_batch_rows }
    }

    /// Returns the maximum row comparisons/copies performed by one ordering step.
    pub const fn work_quantum(self) -> NonZeroUsize {
        self.work_quantum
    }

    /// Returns the maximum rows retained in one emitted view.
    pub const fn output_batch_rows(self) -> NonZeroUsize {
        self.output_batch_rows
    }
}

impl Default for SortExecutionConfig {
    fn default() -> Self {
        Self::new(
            NonZeroUsize::new(super::super::DEFAULT_SORT_WORK_QUANTUM)
                .expect("sort work quantum is nonzero"),
            NonZeroUsize::new(super::super::OUTPUT_BATCH_ROWS)
                .expect("sort output batch size is nonzero"),
        )
    }
}
