use super::stage::SinkStage;
use super::{ResumableSinkKernel, SinkCompletion};
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    self, ErasedResumableOperator, InputProperties, OperatorCapabilities, OperatorMetadata,
    OperatorRole, OrderingGuarantee, ParallelismCapability, PartitioningGuarantee,
};
use common::protocol::pipeline_graph::PipelinePhase;
use common::{Result, VeinError};
use std::any::Any;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

/// Query-owned sink state, with one serial input phase and a committed outcome.
pub struct SinkPipelineState<K: ResumableSinkKernel> {
    metadata: Arc<OperatorMetadata>,
    kernel: Arc<Mutex<K>>,
    completion: Mutex<Option<SinkCompletion>>,
    stage_created: AtomicBool,
}

impl<K: ResumableSinkKernel> SinkPipelineState<K> {
    /// Binds an existing sink kernel to one canonical terminal operator.
    pub fn new(kernel: K, metadata: Arc<OperatorMetadata>) -> Result<Self> {
        if metadata.role != OperatorRole::Sink
            || metadata.children.len() != 1
            || metadata.output_schema.is_some()
        {
            return Err(VeinError::planning("terminal sink requires one input port", None));
        }
        Ok(Self {
            metadata,
            kernel: Arc::new(Mutex::new(kernel)),
            completion: Mutex::new(None),
            stage_created: AtomicBool::new(false),
        })
    }

    /// Returns an outcome only after the completed stage has been combined.
    pub fn completion(&self) -> Result<Option<SinkCompletion>> {
        Ok(self.completion.lock()
            .map_err(|_| VeinError::internal("sink completion mutex poisoned"))?
            .clone())
    }

    fn validate_phase(phase: PipelinePhase) -> Result<()> {
        if matches!(phase, PipelinePhase::Sink(port) if port.index() == 0) {
            Ok(())
        } else {
            Err(VeinError::invalid_input("sink supports only input port 0"))
        }
    }
}

impl<K: ResumableSinkKernel> PipelineOperatorState for SinkPipelineState<K> {
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities> {
        Self::validate_phase(phase)?;
        Ok(OperatorCapabilities::new(
            vec![InputProperties::any()],
            OrderingGuarantee::Unknown,
            PartitioningGuarantee::Unknown,
            ParallelismCapability::SerialWithCombine,
        ))
    }

    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>> {
        Self::validate_phase(phase)?;
        if self.stage_created.swap(true, Ordering::AcqRel) {
            return Err(VeinError::invalid_input("sink input stage was already created"));
        }
        resumable::erase_operator(
            SinkStage::new(Arc::clone(&self.kernel)),
            &self.metadata,
            phase,
        )
    }

    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()> {
        Self::validate_phase(phase)?;
        if !self.stage_created.load(Ordering::Acquire) {
            return Err(VeinError::internal("sink local state cannot be combined before stage creation"));
        }
        let completion = local.downcast::<SinkCompletion>()
            .map_err(|_| VeinError::invalid_input("sink returned invalid completion state"))?;
        let mut stored = self.completion.lock()
            .map_err(|_| VeinError::internal("sink completion mutex poisoned"))?;
        if stored.is_some() {
            return Err(VeinError::internal("sink completion was published more than once"));
        }
        *stored = Some(*completion);
        Ok(())
    }
}
