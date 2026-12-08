use super::{Admission, ResultPermit, ResultProducer, ResultWait};
use crate::pipeline::resumable::{
    self, ErasedResumableOperator, Handoff, InputEvent, LocalStateOperator, OperatorCapabilities,
    OperatorInputPort, OperatorMetadata, OperatorRole, OperatorStep, OrderingGuarantee,
    ParallelismCapability, PartitioningGuarantee, ResumableOperator, WaitCategory,
    executable::PipelineOperatorState,
};
use common::protocol::pipeline_graph::PipelinePhase;
use common::{Result, VeinError};
use std::any::Any;
use std::sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}};

#[cfg(test)]
mod tests;

/// Client-neutral terminal sink; admission precedes requesting upstream data.
pub struct ResultSink {
    producer: ResultProducer,
    schema: Option<arrow::datatypes::SchemaRef>,
    permit: Option<ResultPermit>,
    ended: bool,
}

impl ResultProducer {
    /// Moves this unique producer into a resumable terminal sink.
    pub fn into_sink(self) -> ResultSink { ResultSink { producer: self, schema: None, permit: None, ended: false } }
}

/// Shared terminal state that publishes client views into the bounded result buffer.
pub struct ResultPipelineState {
    metadata: Arc<OperatorMetadata>,
    producer: Mutex<Option<ResultProducer>>,
    stage_created: AtomicBool,
}

impl ResultPipelineState {
    /// Binds one result producer to one canonical client sink.
    pub fn new(producer: ResultProducer, metadata: Arc<OperatorMetadata>) -> Result<Self> {
        if metadata.role != OperatorRole::Sink || metadata.children.len() != 1
            || metadata.output_schema.is_some()
        {
            return Err(VeinError::planning("client result sink requires one input port", None));
        }
        Ok(Self { metadata, producer: Mutex::new(Some(producer)), stage_created: AtomicBool::new(false) })
    }

    fn validate_phase(phase: PipelinePhase) -> Result<()> {
        if matches!(phase, PipelinePhase::Sink(port) if port.index() == 0) { Ok(()) } else { Err(VeinError::invalid_input("client result sink supports only input port 0")) }
    }
}

impl PipelineOperatorState for ResultPipelineState {
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities> {
        Self::validate_phase(phase)?;
        Ok(OperatorCapabilities::new(vec![crate::pipeline::resumable::InputProperties::any()],
                                     OrderingGuarantee::Unknown, PartitioningGuarantee::Unknown, ParallelismCapability::Serial))
    }

    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>> {
        Self::validate_phase(phase)?;
        if self.stage_created.swap(true, Ordering::AcqRel) {
            return Err(VeinError::invalid_input("client result stage was already created"));
        }
        let producer = self.producer.lock()
            .map_err(|_| VeinError::internal("client result producer mutex poisoned"))?
            .take().ok_or_else(|| VeinError::internal("client result producer is unavailable"))?;
        let mut sink = producer.into_sink();
        sink.schema = Some(Arc::clone(&self.metadata.children[0].schema));
        resumable::erase_operator(sink, &self.metadata, phase)
    }

    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()> {
        Self::validate_phase(phase)?;
        if !self.stage_created.load(Ordering::Acquire) {
            return Err(VeinError::internal("client result state cannot combine before stage creation"));
        }
        local.downcast::<()>().map(|_| ())
            .map_err(|_| VeinError::invalid_input("client result sink returned invalid state"))
    }
}

impl ResumableOperator for ResultSink {
    type WaitReason = ResultWait;
    fn wait_category(&self, _: &ResultWait) -> WaitCategory { WaitCategory::ResultCapacity }
    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>> {
        if port.index() != 0 || self.ended {
            return Err(VeinError::invalid_input("result sink received input on an invalid or closed port"));
        }
        let permit = self.permit.take().ok_or_else(|| VeinError::internal("result sink has no input admission permit"))?;
        match input {
            InputEvent::Batch(view) => {
                let view = match &self.schema {
                    Some(schema) => view.with_schema(Arc::clone(schema))?,
                    None => view,
                };
                permit.prepare(view)?.publish()?;
            }
            InputEvent::EndOfInput => {
                drop(permit);
                self.ended = true;
            }
        }
        Ok(Handoff::Accepted)
    }
    fn step(&mut self) -> Result<OperatorStep<ResultWait>> {
        if self.ended {
            self.producer.finish()?;
            return Ok(OperatorStep::Finished);
        }
        if self.permit.is_none() {
            match self.producer.try_acquire()? {
                Admission::Ready(permit) => self.permit = Some(permit),
                Admission::Blocked(wait) => return Ok(OperatorStep::Blocked(wait)),
            }
        }
        Ok(OperatorStep::NeedsInput)
    }
}

impl LocalStateOperator for ResultSink {
    type LocalState = ();
    fn take_local_state(&mut self) -> Result<()> {
        if !self.ended { return Err(VeinError::internal("result sink local state requested before EOF")); }
        Ok(())
    }
}
