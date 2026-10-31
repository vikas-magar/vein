use std::num::NonZeroUsize;

const DEFAULT_ROWS_PER_STEP: usize = 256;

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
}

impl Default for JoinSpillExecutionConfig {
    fn default() -> Self {
        let rows_per_step = NonZeroUsize::new(DEFAULT_ROWS_PER_STEP)
            .unwrap_or(NonZeroUsize::MIN);
        Self::new(rows_per_step)
    }
}
