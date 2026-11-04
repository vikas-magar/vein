use super::{
    config::SortExecutionConfig, input::SortInput, sink::SortSinkStage,
    source::SortSourceStage,
};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::resumable::BatchProcessor;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    self, ErasedResumableOperator, InputProperties, OperatorCapabilities, OperatorMetadata,
    OrderingGuarantee, ParallelismCapability, PartitioningGuarantee,
};
use common::protocol::{LimitSpec, SortPlan, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};
use std::any::Any;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

/// Query-scoped state shared by local sort inputs and the ordered output cursor.
pub struct SortPipelineState {
    plan: SortPlan,
    output_columns: Option<usize>,
    limit: Option<LimitSpec>,
    tracker: QueryMemoryTracker,
    config: SortExecutionConfig,
    metadata: Arc<OperatorMetadata>,
    key_processor: Option<Arc<dyn BatchProcessor>>,
    retained: Mutex<SortInput>,
    output_started: AtomicBool,
}

impl SortPipelineState {
    /// Creates query-owned sort state for one blocking transform node.
    pub fn new(
        plan: SortPlan,
        output_columns: Option<usize>,
        limit: Option<LimitSpec>,
        tracker: QueryMemoryTracker,
        config: SortExecutionConfig,
        metadata: Arc<OperatorMetadata>,
    ) -> Result<Self> {
        Self::new_with_processor(plan, output_columns, limit, tracker, config, None, metadata)
    }

    /// Creates query-owned sort state with an optional computed-key program.
    pub fn new_with_processor(
        plan: SortPlan,
        output_columns: Option<usize>,
        limit: Option<LimitSpec>,
        tracker: QueryMemoryTracker,
        config: SortExecutionConfig,
        key_processor: Option<Arc<dyn BatchProcessor>>,
        metadata: Arc<OperatorMetadata>,
    ) -> Result<Self> {
        if metadata.role != resumable::OperatorRole::Transform || metadata.children.len() != 1 {
            return Err(VeinError::planning(
                "sort requires one blocking input",
                None,
            ));
        }
        Ok(Self {
            plan,
            output_columns,
            limit,
            retained: Mutex::new(SortInput::new(&tracker)?),
            tracker,
            config,
            metadata,
            key_processor,
            output_started: AtomicBool::new(false),
        })
    }

    fn validate_phase(phase: PipelinePhase) -> Result<()> {
        match phase {
            PipelinePhase::Source => Ok(()),
            PipelinePhase::Sink(port) if port.index() == 0 => Ok(()),
            _ => Err(VeinError::invalid_input(
                "sort supports only source and sink port 0 phases",
            )),
        }
    }

    fn lock_retained(&self) -> Result<std::sync::MutexGuard<'_, SortInput>> {
        self.retained
            .lock()
            .map_err(|_| VeinError::internal("sort state mutex poisoned"))
    }
}

impl PipelineOperatorState for SortPipelineState {
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities> {
        Self::validate_phase(phase)?;
        let parallelism = match phase {
            PipelinePhase::Source => ParallelismCapability::Serial,
            PipelinePhase::Sink(_) => ParallelismCapability::CombineLocalState,
            _ => unreachable!(),
        };
        Ok(OperatorCapabilities::new(
            vec![InputProperties::any()],
            OrderingGuarantee::Unknown,
            PartitioningGuarantee::Unknown,
            parallelism,
        ))
    }

    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>> {
        Self::validate_phase(phase)?;
        let stage = match phase {
            PipelinePhase::Sink(_) => {
                let processor = self.key_processor.as_ref().map(|processor| processor.fork()).transpose()?;
                let sink = SortSinkStage::new(processor, self.plan.clone(), self.limit,
                                              self.tracker.clone(), self.config,
                                              self.limit.is_some_and(|limit| limit.count == 0))?;
                resumable::erase_operator(sink, &self.metadata, phase)?
            }
            PipelinePhase::Source => {
                if self.output_started.swap(true, Ordering::AcqRel) {
                    return Err(VeinError::invalid_input(
                        "sort output phase was already opened",
                    ));
                }
                let input = std::mem::replace(&mut *self.lock_retained()?, SortInput::new(&self.tracker)?);
                let source = SortSourceStage::new(input, self.plan.clone(), self.output_columns,
                                                  self.limit, self.tracker.clone(), self.config)?;
                resumable::erase_operator(source, &self.metadata, phase)?
            }
            _ => unreachable!(),
        };
        Ok(stage)
    }

    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()> {
        Self::validate_phase(phase)?;
        if !matches!(phase, PipelinePhase::Sink(_)) {
            return Err(VeinError::invalid_input(
                "only sort sink states can be combined",
            ));
        }
        if self.output_started.load(Ordering::Acquire) {
            return Err(VeinError::invalid_input(
                "cannot combine sort input after output started",
            ));
        }
        let local = local
            .downcast::<SortInput>()
            .map_err(|_| VeinError::invalid_input("sort local state has the wrong type"))?;
        self.lock_retained()?.combine(*local)?;
        Ok(())
    }
}
