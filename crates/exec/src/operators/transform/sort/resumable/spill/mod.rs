//! Resumable sorted-run encoding using the canonical ordering cursor.

use super::{cursor::SortOutputCursor, SortExecutionConfig};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::{DataChunkView, MaterializationReport};
use crate::pipeline::resumable::OperatorStep;
use crate::spill::SpillRun;
use arrow::datatypes::SchemaRef;
use common::protocol::SortPlan;
use common::{Result, VeinError};

mod encoder;
mod queue;
pub(super) use encoder::RunEncoder;
pub(super) use queue::RunSpiller;

pub(in crate::operators::transform::sort) enum RunWriteStep {
    Runnable,
    Finished(SpillRun),
}

/// Owns an unpublished run until ordering and its IPC footer are complete.
/// Dropping the cursor on error or cancellation removes the pending run.
pub(in crate::operators::transform::sort) struct SortRunWriter {
    cursor: SortOutputCursor,
    encoder: Option<RunEncoder>,
    materialization: MaterializationReport,
    tracker: QueryMemoryTracker,
}

impl SortRunWriter {
    pub(in crate::operators::transform::sort) fn new(
        plan: SortPlan,
        inputs: Vec<DataChunkView>,
        schema: SchemaRef,
        tracker: QueryMemoryTracker,
        config: SortExecutionConfig,
    ) -> Result<Self> {
        let cursor = SortOutputCursor::new(
            plan, None, None, inputs, tracker.clone(), config,
        )?;
        let encoder = RunEncoder::new(&schema, &tracker)?;
        Ok(Self {
            cursor,
            encoder: Some(encoder),
            materialization: MaterializationReport::default(),
            tracker,
        })
    }

    /// Advances one ordering quantum or serializes at most one output batch.
    pub(in crate::operators::transform::sort) fn step(&mut self) -> Result<RunWriteStep> {
        self.tracker.check_cancelled()?;
        if self.encoder.is_none() {
            return Err(VeinError::internal("sort spill writer already finished"));
        }
        match self.cursor.step()? {
            OperatorStep::Runnable => Ok(RunWriteStep::Runnable),
            OperatorStep::Output(view) => {
                let report = self.encoder.as_mut().expect("encoder checked above").write(&view)?;
                self.materialization.accumulate(report);
                Ok(RunWriteStep::Runnable)
            }
            OperatorStep::Finished => {
                self.encoder.take().expect("encoder checked above")
                    .finish().map(RunWriteStep::Finished)
            }
            _ => Err(VeinError::internal("sort run requested unavailable input")),
        }
    }

    #[cfg(test)]
    pub(in crate::operators::transform::sort) fn take_report(&mut self) -> MaterializationReport {
        std::mem::take(&mut self.materialization)
    }

}

#[cfg(test)]
mod tests;
