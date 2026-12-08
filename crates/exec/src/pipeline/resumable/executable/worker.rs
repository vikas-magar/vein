use common::{Result, VeinError};
use std::num::NonZeroUsize;

/// Stable worker identity and width for allocating operator-local resources.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerExecutionContext {
    slot: usize,
    count: NonZeroUsize,
}

impl WorkerExecutionContext {
    /// Validates one worker slot within its pipeline width.
    pub fn new(slot: usize, count: NonZeroUsize) -> Result<Self> {
        if slot >= count.get() {
            return Err(VeinError::invalid_input("pipeline worker slot is outside its width"));
        }
        Ok(Self { slot, count })
    }

    /// Single-worker context for direct stage construction and compatibility.
    pub fn single() -> Self {
        Self { slot: 0, count: NonZeroUsize::new(1).expect("one is non-zero") }
    }

    /// Number of a shared integer resource assigned to this worker.
    pub fn share_count(self, total: usize) -> usize {
        let width = self.count.get();
        total / width + usize::from(self.slot < total % width)
    }
}
