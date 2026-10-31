//! Source binding over the shared query scan cursor.
use super::binding::ScanPipelineBinding;
use crate::pipeline::resumable::executable::{OperatorPreparationContext, PipelineOperatorProvider, PipelineOperatorState};
use crate::pipeline::resumable::{BatchProcessor, OperatorMetadata};
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use crate::runtime::checkpoint::IntermediateSourceBinding;
use common::protocol::{DataSource, ExecuteTask, PhysicalPlanNode, PhysicalPlanOperator,
    extension::OperatorNodeId, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};
use std::sync::Arc;

/// Resolves canonical file-source nodes using their registered scan providers.
pub struct ScanPipelineProvider {
    builder: Arc<dyn ExecutorBuilder>,
    task: ExecuteTask,
    scope: Arc<QueryExecutionResources>,
}

impl ScanPipelineProvider {
    /// Binds request identity once, before creating executable pipeline state.
    pub fn new(builder: Arc<dyn ExecutorBuilder>, task: &ExecuteTask,
               scope: Arc<QueryExecutionResources>) -> Result<Self> {
        scope.validate_task(task)?;
        Ok(Self { builder, task: task.clone(), scope })
    }

    fn prepare_scan(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
        target: Option<(Arc<crate::runtime::filter::RuntimeFilterRegistry>, OperatorNodeId)>,
    ) -> Result<Option<Arc<dyn PipelineOperatorState>>> {
        let PhysicalPlanOperator::Pipeline { source, program, .. } = &node.operator else { return Ok(None); };
        if matches!(source.as_ref(), DataSource::Intermediate(_)) { return Ok(None); }
        if phases != [PipelinePhase::Source] {
            return Err(VeinError::invalid_input("scan requested a non-source phase"));
        }
        let processor: Option<Arc<dyn BatchProcessor>> = if program.steps.is_empty() {
            None
        } else {
            Some(Arc::from(self.builder.build_batch_processor(program)?))
        };
        ScanPipelineBinding::new(
            Arc::clone(&self.builder), Arc::clone(source), &self.task, Arc::clone(&self.scope),
            target, metadata, processor,
        ).map(Some)
    }

    fn prepare_intermediate(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
    ) -> Result<Option<Arc<dyn PipelineOperatorState>>> {
        let PhysicalPlanOperator::Pipeline { source, program, .. } = &node.operator else {
            return Ok(None);
        };
        let DataSource::Intermediate(source_id) = source.as_ref() else { return Ok(None); };
        if phases != [PipelinePhase::Source] {
            return Err(VeinError::invalid_input("intermediate source requested a non-source phase"));
        }
        let processor = if program.steps.is_empty() {
            None
        } else {
            Some(Arc::from(self.builder.build_batch_processor(program)?))
        };
        IntermediateSourceBinding::new(
            *source_id, Arc::clone(&self.scope), metadata, processor,
        ).map(|binding| Some(Arc::new(binding) as Arc<dyn PipelineOperatorState>))
    }
}

impl PipelineOperatorProvider for ScanPipelineProvider {
    fn prepare(&self, node: &Arc<PhysicalPlanNode>, metadata: Arc<OperatorMetadata>,
               phases: &[PipelinePhase]) -> Result<Arc<dyn PipelineOperatorState>> {
        if let Some(binding) = self.prepare_scan(node, metadata.clone(), phases, None)? {
            return Ok(binding);
        }
        if let Some(binding) = self.prepare_intermediate(node, metadata.clone(), phases)? {
            return Ok(binding);
        }
        self.builder.prepare_pipeline_operator(node, metadata, phases)
    }

    fn prepare_with_context(
        &self, node: &Arc<PhysicalPlanNode>, metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase], context: &OperatorPreparationContext,
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        let target = if matches!(&node.operator,
            PhysicalPlanOperator::Pipeline { source, .. } if matches!(source.as_ref(), DataSource::File(_))) {
            Some((context.runtime_filter_registry()?,
                context.canonical_node_id(Arc::as_ptr(node) as usize)?))
        } else { None };
        if let Some(binding) = self.prepare_scan(node, metadata.clone(), phases, target)? {
            return Ok(binding);
        }
        if let Some(binding) = self.prepare_intermediate(node, metadata.clone(), phases)? {
            return Ok(binding);
        }
        self.builder.prepare_pipeline_operator_with_context(node, metadata, phases, context)
    }
}
