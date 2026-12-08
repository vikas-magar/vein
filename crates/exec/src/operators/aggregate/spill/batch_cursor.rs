use std::sync::Arc;

use common::Result;

use super::{AggregateIntermediateGroup, AggregateSpillBatch};
use crate::memory::MemoryReservation;

/// Moves decoded spill groups through bounded steps while retaining their leases.
pub(in crate::operators::aggregate) struct AggregateSpillBatchCursor {
    groups: std::vec::IntoIter<AggregateIntermediateGroup>,
    leases: Vec<Arc<MemoryReservation>>,
}

impl From<AggregateSpillBatch> for AggregateSpillBatchCursor {
    fn from(batch: AggregateSpillBatch) -> Self {
        Self {
            groups: batch.groups.into_iter(),
            leases: batch._leases,
        }
    }
}

impl AggregateSpillBatchCursor {
    pub(in crate::operators::aggregate) fn process_next(
        &mut self,
        group_limit: std::num::NonZeroUsize,
        mut process: impl FnMut(
            AggregateIntermediateGroup,
            &[Arc<MemoryReservation>],
        ) -> Result<()>,
    ) -> Result<usize> {
        let mut processed = 0;
        while processed < group_limit.get() {
            let Some(group) = self.groups.next() else {
                break;
            };
            process(group, &self.leases)?;
            processed += 1;
        }
        Ok(processed)
    }

    pub(in crate::operators::aggregate) fn is_empty(&self) -> bool {
        self.groups.as_slice().is_empty()
    }
}
