//! Bounded multi-pass merge ownership for the production sort source.
mod admission;

use super::{spill::RunEncoder, SortExecutionConfig};
use crate::memory::QueryMemoryTracker;
use crate::operators::transform::{limit::LimitWindow, sort::spill_merge::SortSpillMergeCursor};
use crate::pipeline::resumable::OperatorStep;
use crate::spill::SpillRun;
use arrow::datatypes::SchemaRef;
use common::protocol::{LimitSpec, SortPlan};
use common::{Result, VeinError};
use std::collections::VecDeque;

pub(super) struct ExternalSortCursor {
    remaining: VecDeque<SpillRun>,
    next_pass: Vec<SpillRun>,
    cursor: Option<SortSpillMergeCursor>,
    encoder: Option<RunEncoder>,
    final_merge: bool,
    finished: bool,
    plan: SortPlan,
    schema: SchemaRef,
    output_columns: usize,
    tracker: QueryMemoryTracker,
    config: SortExecutionConfig,
    window: Option<LimitWindow>,
    merge_fan_in: usize,
    active_group_count: usize,
}

impl ExternalSortCursor {
    pub(super) fn new(runs: Vec<SpillRun>, plan: SortPlan, schema: SchemaRef,
        output_columns: Option<usize>, limit: Option<LimitSpec>,
        tracker: QueryMemoryTracker, config: SortExecutionConfig) -> Result<Self> {
        let output_columns = output_columns.unwrap_or(schema.fields().len());
        if output_columns > schema.fields().len() {
            return Err(VeinError::planning("ORDER output width exceeds the spill input schema", None));
        }
        Ok(Self { remaining: runs.into(), next_pass: Vec::new(), cursor: None, encoder: None,
            final_merge: false, finished: false, plan, schema, output_columns, tracker, config,
            window: limit.map(|limit| LimitWindow::new(limit.offset, limit.count)),
            merge_fan_in: crate::operators::transform::sort::SPILL_MERGE_FAN_IN,
            active_group_count: 0 })
    }

    pub(super) fn step(&mut self) -> Result<OperatorStep<()>> {
        self.tracker.check_cancelled()?;
        if self.finished { return Ok(OperatorStep::Finished); }
        if self.window.as_ref().is_some_and(LimitWindow::is_complete) {
            self.finish();
            return Ok(OperatorStep::Finished);
        }
        if self.cursor.is_none() {
            return self.start_group();
        }
        let result = self.cursor.as_mut().expect("cursor checked above").step();
        let step = match result {
            Ok(step) => step,
            Err(error) => {
                self.retry_group(error)?;
                return Ok(OperatorStep::Runnable);
            }
        };
        match step {
            OperatorStep::Runnable => Ok(OperatorStep::Runnable),
            OperatorStep::Output(view) => {
                if let Some(encoder) = &mut self.encoder {
                    encoder.write(&view)?;
                    Ok(OperatorStep::Runnable)
                } else {
                    let view = match &mut self.window {
                        Some(window) => window.apply(view)?,
                        None => Some(view),
                    };
                    Ok(view.map_or(OperatorStep::Runnable, OperatorStep::Output))
                }
            }
            OperatorStep::Finished => {
                self.cursor = None;
                self.remaining.drain(..self.active_group_count);
                self.active_group_count = 0;
                if let Some(encoder) = self.encoder.take() {
                    self.next_pass.push(encoder.finish()?);
                }
                if self.final_merge { self.finish(); }
                Ok(OperatorStep::Runnable)
            }
            _ => Err(VeinError::internal("sort merge requested unavailable input")),
        }
    }

    fn start_group(&mut self) -> Result<OperatorStep<()>> {
        if self.remaining.is_empty() {
            if self.next_pass.is_empty() {
                self.finish();
                return Ok(OperatorStep::Finished);
            }
            self.remaining = std::mem::take(&mut self.next_pass).into();
            return Ok(OperatorStep::Runnable);
        }
        if self.remaining.len() == 1 && !self.next_pass.is_empty() {
            self.next_pass.extend(self.remaining.pop_front());
            return Ok(OperatorStep::Runnable);
        }
        let (cursor, count, final_merge) = self.admit_group()?;
        self.active_group_count = count;
        if !final_merge {
            self.encoder = Some(RunEncoder::new(&self.schema, &self.tracker)?);
        }
        self.final_merge = final_merge;
        self.cursor = Some(cursor);
        Ok(OperatorStep::Runnable)
    }

    fn finish(&mut self) {
        self.cursor = None;
        self.encoder = None;
        self.remaining.clear();
        self.next_pass.clear();
        self.active_group_count = 0;
        self.finished = true;
    }
}
