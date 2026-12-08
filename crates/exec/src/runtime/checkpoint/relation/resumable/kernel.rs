use crate::operators::sink::resumable::{ResumableSinkKernel, SinkCompletion};
use crate::pipeline::DataChunkView;
use common::{Result, VeinError};

use super::super::IntermediateRelation;

/// Resumable sink adapter using the relation's canonical append and seal operations.
pub(crate) struct IntermediateRelationKernel {
    relation: IntermediateRelation,
    rows: u64,
    finished: bool,
}

impl IntermediateRelationKernel {
    pub(crate) fn new(relation: IntermediateRelation) -> Self {
        Self { relation, rows: 0, finished: false }
    }
}

impl Drop for IntermediateRelationKernel {
    fn drop(&mut self) {
        if !self.finished && let Ok(mut state) = self.relation.state.lock() {
            *state = super::super::state::CheckpointState::Failed;
        }
    }
}

impl ResumableSinkKernel for IntermediateRelationKernel {
    fn push_view(&mut self, view: &DataChunkView) -> Result<()> {
        if self.finished {
            return Err(VeinError::internal("checkpoint sink received input after finalization"));
        }
        let rows = u64::try_from(view.num_rows())
            .map_err(|_| VeinError::internal("checkpoint sink row count overflow"))?;
        let total = self.rows.checked_add(rows)
            .ok_or_else(|| VeinError::internal("checkpoint sink row count overflow"))?;
        self.relation.append(view.clone())?;
        self.rows = total;
        Ok(())
    }

    fn finish(&mut self) -> Result<SinkCompletion> {
        if self.finished {
            return Err(VeinError::internal("checkpoint sink finalized more than once"));
        }
        self.relation.seal()?;
        self.finished = true;
        Ok(SinkCompletion { rows: self.rows, write_receipt: None })
    }
}
