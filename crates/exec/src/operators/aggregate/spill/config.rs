use std::num::NonZeroUsize;

use super::SPILL_RECORD_BATCH_SIZE;

/// Bounds aggregate spill work performed by one resumable operator step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::operators::aggregate) struct AggregateSpillExecutionConfig {
    groups_per_step: NonZeroUsize,
}

impl AggregateSpillExecutionConfig {
    pub(in crate::operators::aggregate) const fn new(groups_per_step: NonZeroUsize) -> Self {
        Self { groups_per_step }
    }

    pub(in crate::operators::aggregate) const fn groups_per_step(self) -> NonZeroUsize {
        self.groups_per_step
    }
}

impl Default for AggregateSpillExecutionConfig {
    fn default() -> Self {
        let groups_per_step = NonZeroUsize::new(SPILL_RECORD_BATCH_SIZE)
            .unwrap_or(NonZeroUsize::MIN);
        Self::new(groups_per_step)
    }
}
