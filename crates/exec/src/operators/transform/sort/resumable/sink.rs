use super::{
    SortExecutionConfig,
    cursor::SortOutputCursor, input::SortInput, spill::RunSpiller,
};
use crate::memory::{MemoryReservation, QueryMemoryTracker};
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::{BatchProcessor, Handoff, InputEvent, LocalStateOperator,
                                 OperatorInputPort, OperatorStep, ResumableOperator};
use common::protocol::{LimitSpec, SortPlan};
use common::{Result, VeinError};
use std::convert::Infallible;

mod top_n;

pub(super) struct SortSinkStage {
    local: Option<SortInput>,
    processor: Option<Box<dyn BatchProcessor>>,
    pending: Option<DataChunkView>,
    ready: Option<DataChunkView>,
    spill: Option<RunSpiller>,
    plan: SortPlan,
    limit: Option<LimitSpec>,
    tracker: QueryMemoryTracker,
    config: SortExecutionConfig,
    discard: bool,
    local_top_n: Option<SortOutputCursor>,
    local_candidate_workspace: Option<MemoryReservation>,
    local_top_n_started: bool,
    ended: bool,
    finished: bool,
}

impl SortSinkStage {
    pub(super) fn new(processor: Option<Box<dyn BatchProcessor>>, plan: SortPlan,
                      limit: Option<LimitSpec>, tracker: QueryMemoryTracker,
                      config: SortExecutionConfig, discard: bool) -> Result<Self> {
        Ok(Self {
            local: Some(SortInput::new(&tracker)?),
            processor,
            pending: None,
            ready: None,
            spill: None,
            plan,
            limit,
            tracker,
            config,
            discard,
            local_top_n: None,
            local_candidate_workspace: None,
            local_top_n_started: false,
            ended: false,
            finished: false,
        })
    }

    fn flush(&mut self, extra: Option<DataChunkView>) -> Result<()> {
        let local = self.local.as_mut().ok_or_else(|| VeinError::internal("sort input was taken"))?;
        local.release_workspace();
        let mut views = std::mem::take(&mut local.views);
        views.extend(extra);
        let schema = local.schema.clone().ok_or_else(|| VeinError::internal("sort schema is missing"))?;
        self.spill = Some(RunSpiller::new(views, self.plan.clone(), schema,
                                          self.tracker.clone(), self.config));
        Ok(())
    }

    fn retain_ready(&mut self) -> Result<()> {
        let Some(mut view) = self.ready.take() else { return Ok(()); };
        let local = self.local.as_mut().ok_or_else(|| VeinError::internal("sort input was taken"))?;
        local.validate_schema(&view)?;
        if let Err(error) = SortInput::account(&mut view, &self.tracker) {
            if matches!(error, VeinError::ResourceExhausted { .. }) && !local.views.is_empty() {
                self.ready = Some(view);
                return self.flush(None);
            }
            return Err(error);
        }
        if !local.runs.is_empty() { return self.flush(Some(view)); }
        match local.retain(&view) {
            Ok(()) => Ok(()),
            Err(VeinError::ResourceExhausted { .. }) => self.flush(Some(view)),
            Err(error) => Err(error),
        }
    }
}

impl ResumableOperator for SortSinkStage {
    type WaitReason = Infallible;

    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>> {
        if port.index() != 0 { return Err(VeinError::invalid_input("sort has only input port 0")); }
        if self.ended || self.finished { return Err(VeinError::invalid_input("sort input is closed")); }
        if self.pending.is_some() || self.ready.is_some() || self.spill.is_some() {
            return Ok(Handoff::Retry(input));
        }
        match input {
            InputEvent::Batch(view) => self.pending = Some(view),
            InputEvent::EndOfInput => self.ended = true,
        }
        Ok(Handoff::Accepted)
    }

    fn step(&mut self) -> Result<OperatorStep<Infallible>> {
        self.tracker.check_cancelled()?;
        if self.finished { return Err(VeinError::internal("sort sink already finished")); }
        if let Some(spill) = &mut self.spill {
            let local = self.local.as_mut().ok_or_else(|| VeinError::internal("sort input was taken"))?;
            if spill.step(&mut local.runs)? { self.spill = None; }
            return Ok(OperatorStep::Runnable);
        }
        if self.ready.is_some() {
            self.retain_ready()?;
            return Ok(OperatorStep::Runnable);
        }
        if let Some(view) = self.pending.take() {
            if !self.discard {
                self.ready = match &mut self.processor {
                    Some(processor) => processor.process(view)?,
                    None => Some(view),
                }.filter(|view| !view.is_empty());
            }
            return Ok(OperatorStep::Runnable);
        }
        if self.local_top_n.is_some() {
            let step = self.local_top_n.as_mut()
                .ok_or_else(|| VeinError::internal("local Top-N cursor is missing"))?
                .step()?;
            return match step {
                OperatorStep::Output(view) => {
                    self.retain_local_candidate(view)?;
                    Ok(OperatorStep::Runnable)
                }
                OperatorStep::Runnable => Ok(OperatorStep::Runnable),
                OperatorStep::Finished => {
                    self.local_top_n = None;
                    self.finish_local_top_n()?;
                    self.finished = true;
                    Ok(OperatorStep::Finished)
                }
                _ => Err(VeinError::internal("local Top-N cursor requested unavailable input")),
            };
        }
        if self.ended {
            if self.start_local_top_n()? { return Ok(OperatorStep::Runnable); }
            self.finished = true;
            return Ok(OperatorStep::Finished);
        }
        Ok(OperatorStep::NeedsInput)
    }
}

impl LocalStateOperator for SortSinkStage {
    type LocalState = SortInput;

    fn take_local_state(&mut self) -> Result<SortInput> {
        if !self.finished { return Err(VeinError::internal("sort input has not finished")); }
        self.local.take().ok_or_else(|| VeinError::internal("sort input was already taken"))
    }
}
