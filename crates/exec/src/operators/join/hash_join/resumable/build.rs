use crate::operators::join::hash_join::BuildResult;
use crate::operators::join::hash_join::BuildSink;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::{Handoff, InputEvent, LocalStateOperator, OperatorInputPort,
                                 OperatorStep, ResumableOperator};
use common::{Result, VeinError};
use std::convert::Infallible;

/// Bounded input adapter for one worker's query-accounted hash build.
pub(super) struct JoinBuildStage {
    sink: Option<BuildSink>,
    input: Option<DataChunkView>,
    ended: bool,
    finished: bool,
}

impl JoinBuildStage {
    pub(super) fn new(sink: BuildSink) -> Self {
        Self { sink: Some(sink), input: None, ended: false, finished: false }
    }
}

impl ResumableOperator for JoinBuildStage {
    type WaitReason = Infallible;

    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>> {
        if port.index() != 1 { return Err(VeinError::invalid_input("join build accepts input port 1 only")); }
        if self.ended || self.finished { return Err(VeinError::invalid_input("join build input is closed")); }
        if self.input.is_some() { return Ok(Handoff::Retry(input)); }
        match input {
            InputEvent::Batch(batch) => self.input = Some(batch),
            InputEvent::EndOfInput => self.ended = true,
        }
        Ok(Handoff::Accepted)
    }

    fn step(&mut self) -> Result<OperatorStep<Self::WaitReason>> {
        if self.finished { return Err(VeinError::internal("join build stage already finished")); }
        if let Some(input) = self.input.take() {
            self.sink.as_mut().ok_or_else(|| VeinError::internal("join build sink disappeared"))?
                .accumulate(input)?;
            return Ok(OperatorStep::Runnable);
        }
        if self.ended {
            self.sink.as_mut().ok_or_else(|| VeinError::internal("join build sink disappeared"))?
                .complete()?;
            self.finished = true;
            return Ok(OperatorStep::Finished);
        }
        Ok(OperatorStep::NeedsInput)
    }
}

impl LocalStateOperator for JoinBuildStage {
    type LocalState = BuildResult;

    fn take_local_state(&mut self) -> Result<Self::LocalState> {
        if !self.finished { return Err(VeinError::internal("join build state requested before EOF")); }
        let sink = self.sink.take().ok_or_else(|| VeinError::internal("join build state taken twice"))?;
        sink.finish_with_spill()
    }
}
