use super::{cursor::SortOutputCursor, external::ExternalSortCursor, input::SortInput,
    spill::RunSpiller, SortExecutionConfig};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::resumable::{Handoff, InputEvent, LocalStateOperator, OperatorInputPort,
    OperatorStep, ResumableOperator};
use common::protocol::{LimitSpec, SortPlan};
use common::{Result, VeinError};

pub(super) struct SortSourceStage {
    cursor: Option<SortOutputCursor>,
    external: Option<ExternalSortCursor>,
    input: Option<SortInput>,
    spill: Option<RunSpiller>,
    plan: SortPlan,
    output_columns: Option<usize>,
    limit: Option<LimitSpec>,
    tracker: QueryMemoryTracker,
    config: SortExecutionConfig,
    finished: bool,
}

impl SortSourceStage {
    pub(super) fn new(mut input: SortInput, plan: SortPlan, output_columns: Option<usize>,
        limit: Option<LimitSpec>, tracker: QueryMemoryTracker, config: SortExecutionConfig) -> Result<Self> {
        let (cursor, spill, input) = if input.runs.is_empty() {
            let cursor = SortOutputCursor::new(plan.clone(), output_columns, limit,
                input.views, tracker.clone(), config)?.with_workspace(input.workspace);
            (Some(cursor), None, None)
        } else {
            input.release_workspace();
            let schema = input.schema.clone().ok_or_else(|| VeinError::internal("sort spill schema is missing"))?;
            let spill = RunSpiller::new(std::mem::take(&mut input.views), plan.clone(), schema,
                tracker.clone(), config);
            (None, Some(spill), Some(input))
        };
        Ok(Self { cursor, external: None, input, spill, plan, output_columns, limit,
            tracker, config, finished: false })
    }

    fn advance(&mut self) -> Result<OperatorStep<()>> {
        self.tracker.check_cancelled()?;
        if let Some(cursor) = &mut self.cursor { return cursor.step(); }
        if let Some(external) = &mut self.external { return external.step(); }
        if let Some(spill) = &mut self.spill {
            let input = self.input.as_mut().ok_or_else(|| VeinError::internal("sort input is missing"))?;
            if spill.step(&mut input.runs)? { self.spill = None; }
            return Ok(OperatorStep::Runnable);
        }
        let input = self.input.take().ok_or_else(|| VeinError::internal("sort source has no input"))?;
        let schema = input.schema.ok_or_else(|| VeinError::internal("sort spill schema is missing"))?;
        self.external = Some(ExternalSortCursor::new(input.runs, self.plan.clone(), schema,
            self.output_columns, self.limit, self.tracker.clone(), self.config)?);
        Ok(OperatorStep::Runnable)
    }
}

impl ResumableOperator for SortSourceStage {
    type WaitReason = ();

    fn push_input(&mut self, _: OperatorInputPort, _: InputEvent) -> Result<Handoff<InputEvent>> {
        Err(VeinError::invalid_input("sort output phase does not accept input"))
    }

    fn step(&mut self) -> Result<OperatorStep<()>> {
        if self.finished { return Err(VeinError::internal("sort output already finished")); }
        let step = self.advance()?;
        if matches!(step, OperatorStep::Finished) {
            self.cursor = None;
            self.external = None;
            self.finished = true;
        }
        Ok(step)
    }
}

impl LocalStateOperator for SortSourceStage {
    type LocalState = ();

    fn take_local_state(&mut self) -> Result<()> {
        if !self.finished { return Err(VeinError::internal("sort output has not finished")); }
        Ok(())
    }
}
