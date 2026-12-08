use super::{ResumableSinkKernel, SinkCompletion};
use crate::pipeline::resumable::{
    Handoff, InputEvent, LocalStateOperator, OperatorInputPort, OperatorStep, ResumableOperator,
};
use common::{Result, VeinError};
use std::sync::{Arc, Mutex};

/// Single-input stage that finalizes its shared sink kernel only after EOF.
pub(super) struct SinkStage<K> {
    kernel: Arc<Mutex<K>>,
    ended: bool,
    completion: Option<SinkCompletion>,
    finish_attempted: bool,
    local_state_taken: bool,
}

impl<K> SinkStage<K> {
    pub(super) fn new(kernel: Arc<Mutex<K>>) -> Self {
        Self { kernel, ended: false, completion: None, finish_attempted: false, local_state_taken: false }
    }
}

impl<K: ResumableSinkKernel> ResumableOperator for SinkStage<K> {
    type WaitReason = std::convert::Infallible;

    fn push_input(
        &mut self,
        port: OperatorInputPort,
        input: InputEvent,
    ) -> Result<Handoff<InputEvent>> {
        if port.index() != 0 || self.ended || self.finish_attempted {
            return Err(VeinError::invalid_input("sink received input on an invalid or closed port"));
        }
        match input {
            InputEvent::Batch(view) => {
                self.kernel.lock()
                    .map_err(|_| VeinError::internal("sink kernel mutex poisoned"))?
                    .push_view(&view)?;
            }
            InputEvent::EndOfInput => self.ended = true,
        }
        Ok(Handoff::Accepted)
    }

    fn step(&mut self) -> Result<OperatorStep<Self::WaitReason>> {
        if self.finish_attempted {
            if self.completion.is_some() {
                return Ok(OperatorStep::Finished);
            }
            return Err(VeinError::internal("sink finalization previously failed"));
        }
        if !self.ended {
            return Ok(OperatorStep::NeedsInput);
        }
        self.finish_attempted = true;
        let completion = self.kernel.lock()
            .map_err(|_| VeinError::internal("sink kernel mutex poisoned"))?
            .finish()?;
        self.completion = Some(completion);
        Ok(OperatorStep::Finished)
    }
}

impl<K: ResumableSinkKernel> LocalStateOperator for SinkStage<K> {
    type LocalState = SinkCompletion;

    fn take_local_state(&mut self) -> Result<Self::LocalState> {
        if self.completion.is_none() || self.local_state_taken {
            return Err(VeinError::internal("sink completion is available once, after finalization"));
        }
        self.local_state_taken = true;
        self.completion.take()
            .ok_or_else(|| VeinError::internal("sink completion disappeared"))
    }
}
