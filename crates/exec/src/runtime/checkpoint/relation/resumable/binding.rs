use std::any::Any;
use std::sync::Arc;

use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    self, BatchProcessor, ErasedResumableOperator, OperatorCapabilities, OperatorMetadata,
    OperatorRole, OrderingGuarantee, ParallelismCapability, PartitioningGuarantee,
};
use crate::runtime::QueryExecutionResources;
use common::protocol::pipeline_graph::PipelinePhase;
use common::{Result, VeinError};

use super::source::IntermediateSourceStage;

/// Query-owned binding for one canonical intermediate source node.
pub(crate) struct IntermediateSourceBinding {
    source_id: common::identifiers::IntermediateSourceId,
    resources: Arc<QueryExecutionResources>,
    metadata: Arc<OperatorMetadata>,
    processor: Option<Arc<dyn BatchProcessor>>,
}

impl IntermediateSourceBinding {
    pub(crate) fn new(
        source_id: common::identifiers::IntermediateSourceId,
        resources: Arc<QueryExecutionResources>,
        metadata: Arc<OperatorMetadata>,
        processor: Option<Arc<dyn BatchProcessor>>,
    ) -> Result<Self> {
        if metadata.role != OperatorRole::Source
            || !metadata.children.is_empty()
            || metadata.output_schema.is_none()
        {
            return Err(VeinError::planning("intermediate source requires childless source metadata", None));
        }
        Ok(Self { source_id, resources, metadata, processor })
    }

    fn validate(phase: PipelinePhase) -> Result<()> {
        if phase == PipelinePhase::Source {
            Ok(())
        } else {
            Err(VeinError::invalid_input("intermediate source supports only the source phase"))
        }
    }
}

impl PipelineOperatorState for IntermediateSourceBinding {
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities> {
        Self::validate(phase)?;
        Ok(OperatorCapabilities::new(
            vec![], OrderingGuarantee::Unknown, PartitioningGuarantee::Unknown,
            ParallelismCapability::Serial,
        ))
    }

    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>> {
        Self::validate(phase)?;
        let source = self.resources.intermediate_source(self.source_id)?;
        let processor = self.processor.as_ref().map(|processor| processor.fork()).transpose()?;
        let stage = IntermediateSourceStage::new(
            source, processor, self.resources.cancellation().clone(),
        );
        resumable::erase_operator(stage, &self.metadata, phase)
    }

    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()> {
        Self::validate(phase)?;
        local.downcast::<()>()
            .map(|_| ())
            .map_err(|_| VeinError::internal("invalid intermediate source local state"))
    }
}
