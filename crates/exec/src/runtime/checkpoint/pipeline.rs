use std::sync::Arc;

use crate::operators::sink::resumable::SinkPipelineState;
use crate::operators::source::scan::cursor::ScanPipelineProvider;
use crate::pipeline::resumable::executable::{
    OperatorPreparationContext, PipelineOperatorProvider, PipelineOperatorState,
};
use crate::pipeline::resumable::OperatorMetadata;
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use crate::runtime::checkpoint::relation::resumable::IntermediateRelationKernel;
use common::protocol::{
    DataSink, ExecuteTask, PhysicalPlanNode, PhysicalPlanOperator,
    pipeline_graph::PipelinePhase,
};
use common::{Result, VeinError};

use super::relation::IntermediateRelation;

/// Adds checkpoint source/sink bindings around the existing generic scan/provider path.
pub(crate) struct CheckpointPipelineProvider {
    scans: ScanPipelineProvider,
    relation: IntermediateRelation,
}

impl CheckpointPipelineProvider {
    pub(crate) fn new(
        builder: Arc<dyn ExecutorBuilder>,
        task: &ExecuteTask,
        resources: Arc<QueryExecutionResources>,
        relation: IntermediateRelation,
    ) -> Result<Self> {
        Ok(Self {
            scans: ScanPipelineProvider::new(Arc::clone(&builder), task, Arc::clone(&resources))?,
            relation,
        })
    }

    fn checkpoint_operator(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
    ) -> Result<Option<Arc<dyn PipelineOperatorState>>> {
        match &node.operator {
            PhysicalPlanOperator::Sink { sink, .. } => {
                if phases != [PipelinePhase::Sink(crate::pipeline::resumable::OperatorInputPort::new(0))] {
                    return Err(VeinError::invalid_input("checkpoint sink requested an unsupported phase"));
                }
                let DataSink::Client { schema } = sink.as_ref() else {
                    return Err(VeinError::planning("checkpoint producer requires a client-result plan", None));
                };
                if self.relation.schema_ref().as_ref() != &schema.to_arrow() {
                    return Err(VeinError::planning("checkpoint sink schema differs from its relation", None));
                }
                let kernel = IntermediateRelationKernel::new(self.relation.clone());
                Ok(Some(Arc::new(SinkPipelineState::new(kernel, metadata)?)))
            }
            _ => Ok(None),
        }
    }

    fn prepare_inner(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
        context: Option<&OperatorPreparationContext>,
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        if let Some(state) = self.checkpoint_operator(node, metadata.clone(), phases)? {
            return Ok(state);
        }
        match context {
            Some(context) => self.scans.prepare_with_context(node, metadata, phases, context),
            None => self.scans.prepare(node, metadata, phases),
        }
    }
}

impl PipelineOperatorProvider for CheckpointPipelineProvider {
    fn prepare(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        self.prepare_inner(node, metadata, phases, None)
    }

    fn prepare_with_context(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
        context: &OperatorPreparationContext,
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        self.prepare_inner(node, metadata, phases, Some(context))
    }
}
