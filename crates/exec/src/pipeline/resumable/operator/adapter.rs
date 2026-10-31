use super::{ErasedResumableOperator, ErasedWaitReason, LocalStateOperator};
use crate::pipeline::resumable::{Handoff, InputEvent, OperatorInputPort, OperatorMetadata, OperatorRole, OperatorStep};
use common::protocol::pipeline_graph::PipelinePhase;
use common::{Result, VeinError};
use std::any::Any;

/// One-time type erasure for a typed operator stage.
pub(crate) struct OperatorAdapter<O> {
    operator: O,
    role: OperatorRole,
    input_closed: Vec<Option<bool>>,
    stop_input_port: Option<usize>,
    pending_output: bool,
    finished: bool,
    local_state_taken: bool,
}

impl<O: LocalStateOperator> OperatorAdapter<O> {
    #[cfg(test)]
    pub(crate) fn new(operator: O, metadata: &OperatorMetadata) -> Self {
        Self { operator, role: metadata.role, input_closed: vec![Some(false); metadata.children.len()],
            stop_input_port: (metadata.role == OperatorRole::Transform).then_some(0),
            pending_output: false, finished: false, local_state_taken: false }
    }
    pub(crate) fn for_phase(operator: O, metadata: &OperatorMetadata, phase: PipelinePhase) -> Result<Self> {
        let mut input_closed = vec![None; metadata.children.len()];
        if let Some(port) = phase.input_port() {
            let slot = input_closed.get_mut(port.index()).ok_or_else(||
                VeinError::invalid_input("operator phase references a missing input port"))?;
            *slot = Some(false);
        }
        Ok(Self { operator, role: phase.role(), input_closed,
            stop_input_port: match phase { PipelinePhase::Transform(port) => Some(port.index()), _ => None },
            pending_output: false, finished: false, local_state_taken: false })
    }
}

impl<O: LocalStateOperator> ErasedResumableOperator for OperatorAdapter<O> {
    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>> {
        if self.finished || self.pending_output { return Err(VeinError::internal("stage cannot accept input in its current state")); }
        if self.role == OperatorRole::Source { return Err(VeinError::invalid_input("source stages do not accept upstream input")); }
        let closed = self.input_closed.get_mut(port.index()).and_then(Option::as_mut)
            .ok_or_else(|| VeinError::invalid_input("input port does not exist on this stage"))?;
        if *closed { return Err(VeinError::invalid_input("input port already reached end-of-input")); }
        let closes_input = matches!(input, InputEvent::EndOfInput);
        match self.operator.push_input(port, input)? {
            Handoff::Accepted => { *closed |= closes_input; Ok(Handoff::Accepted) }
            Handoff::Retry(input) => Ok(Handoff::Retry(input)),
        }
    }

    fn step(&mut self) -> Result<OperatorStep<ErasedWaitReason>> {
        if self.finished || self.pending_output { return Err(VeinError::internal("stage cannot be stepped before output acknowledgement or after finish")); }
        let step = self.operator.step()?;
        match step {
            OperatorStep::Output(_) if self.role == OperatorRole::Sink => Err(VeinError::internal("sink stages cannot produce output batches")),
            OperatorStep::Output(view) => { self.pending_output = true; Ok(OperatorStep::Output(view)) }
            OperatorStep::NeedsInput if self.input_closed.iter().flatten().all(|closed| *closed) =>
                Err(VeinError::internal("stage cannot request input after all active ports are closed")),
            OperatorStep::Blocked(reason) => {
                let category = self.operator.wait_category(&reason);
                Ok(OperatorStep::Blocked(ErasedWaitReason::new(reason, category)))
            }
            OperatorStep::StopInput => self.stop_input(),
            OperatorStep::Finished if self.role != OperatorRole::Source && !self.input_closed.iter().flatten().all(|closed| *closed) =>
                Err(VeinError::internal("transform or sink finished before end-of-input")),
            OperatorStep::Finished => { self.finished = true; Ok(OperatorStep::Finished) }
            OperatorStep::Runnable => Ok(OperatorStep::Runnable),
            OperatorStep::NeedsInput => Ok(OperatorStep::NeedsInput),
        }
    }

    fn acknowledge_output(&mut self) -> Result<()> {
        if !self.pending_output { return Err(VeinError::internal("stage has no output awaiting acknowledgement")); }
        self.pending_output = false;
        Ok(())
    }
    fn take_local_state(&mut self) -> Result<Box<dyn Any + Send>> {
        if !self.finished || self.local_state_taken { return Err(VeinError::internal("local state is available once, after stage completion")); }
        let local = self.operator.take_local_state()?;
        self.local_state_taken = true;
        Ok(Box::new(local))
    }
}

impl<O: LocalStateOperator> OperatorAdapter<O> {
    fn stop_input(&mut self) -> Result<OperatorStep<ErasedWaitReason>> {
        let port = self.stop_input_port.ok_or_else(|| VeinError::internal("only a streaming transform can stop upstream input"))?;
        let closed = self.input_closed.get_mut(port).and_then(Option::as_mut)
            .ok_or_else(|| VeinError::internal("stop-input port is not active"))?;
        if *closed { return Err(VeinError::internal("stage requested an upstream stop after input EOF")); }
        *closed = true;
        Ok(OperatorStep::StopInput)
    }
}
