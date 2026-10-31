use super::{RunWriteStep, SortRunWriter};
use crate::memory::QueryMemoryTracker;
use crate::operators::transform::sort::resumable::SortExecutionConfig;
use crate::pipeline::DataChunkView;
use crate::spill::SpillRun;
use arrow::datatypes::SchemaRef;
use common::protocol::SortPlan;
use common::{Result, VeinError};
use std::collections::VecDeque;

/// Flushes owned views one bounded ordering/encoding step at a time.
pub(in crate::operators::transform::sort::resumable) struct RunSpiller {
    inputs: VecDeque<DataChunkView>,
    offset: usize,
    rows: usize,
    writer: Option<SortRunWriter>,
    plan: SortPlan,
    schema: SchemaRef,
    tracker: QueryMemoryTracker,
    config: SortExecutionConfig,
}

impl RunSpiller {
    pub(in crate::operators::transform::sort::resumable) fn new(
        inputs: Vec<DataChunkView>, plan: SortPlan, schema: SchemaRef,
        tracker: QueryMemoryTracker, config: SortExecutionConfig,
    ) -> Self {
        Self { inputs: inputs.into(), offset: 0, rows: 0, writer: None,
            plan, schema, tracker, config }
    }

    /// Returns true after all input ownership has moved into committed runs.
    pub(in crate::operators::transform::sort::resumable) fn step(
        &mut self, runs: &mut Vec<SpillRun>,
    ) -> Result<bool> {
        self.tracker.check_cancelled()?;
        if let Some(writer) = &mut self.writer {
            match writer.step() {
                Ok(RunWriteStep::Runnable) => {}
                Ok(RunWriteStep::Finished(run)) => {
                    runs.push(run);
                    self.writer = None;
                    self.offset += self.rows;
                }
                Err(VeinError::ResourceExhausted { resource, .. })
                    if self.rows > 1 && matches!(resource.as_str(),
                        "sort row references" | "sort merge scratch" | "sort comparator cache") =>
                {
                    self.writer = None;
                    self.rows = self.rows.div_ceil(2);
                }
                Err(error) => return Err(error),
            }
            return Ok(false);
        }
        let Some(input) = self.inputs.front() else { return Ok(true); };
        if self.offset >= input.num_rows() {
            self.inputs.pop_front();
            self.offset = 0;
            self.rows = 0;
            return Ok(false);
        }
        let remaining = input.num_rows() - self.offset;
        if self.rows == 0 { self.rows = remaining.min(self.config.work_quantum().get()); }
        self.rows = self.rows.min(remaining);
        let window = input.clone().into_selection(input.selection().slice(self.offset, self.rows))?;
        let config = SortExecutionConfig::new(self.config.work_quantum(),
            self.config.output_batch_rows().min(self.config.work_quantum()));
        self.writer = Some(SortRunWriter::new(self.plan.clone(), vec![window],
            self.schema.clone(), self.tracker.clone(), config)?);
        Ok(false)
    }
}
