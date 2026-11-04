use std::sync::Arc;

use crate::operators::aggregate::resumable::AggregatePipelineState;
use crate::operators::transform::sort::{SortExecutionConfig, SortPipelineState};
use crate::pipeline::resumable::executable::{
    OperatorPreparationContext, PipelineOperatorState,
};
use crate::pipeline::resumable::OperatorMetadata;
use crate::runtime::ExecutorBuilder;
use common::protocol::{PhysicalPlanNode, PhysicalPlanOperator, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};

use super::DefaultExecutorBuilder;

pub(super) fn prepare(
    builder: &DefaultExecutorBuilder,
    node: &Arc<PhysicalPlanNode>,
    metadata: Arc<OperatorMetadata>,
    phases: &[PipelinePhase],
    context: &OperatorPreparationContext,
) -> Result<Option<Arc<dyn PipelineOperatorState>>> {
    let state: Arc<dyn PipelineOperatorState> = match &node.operator {
        PhysicalPlanOperator::Aggregate { plan, .. }
        | PhysicalPlanOperator::Distinct { plan, .. } => {
            let registry = builder.function_registry().ok_or_else(|| {
                VeinError::planning("aggregate execution requires a function registry", None)
            })?;
            Arc::new(AggregatePipelineState::new(
                plan.clone(), context.memory_tracker(), registry, metadata,
            )?)
        }
        PhysicalPlanOperator::Sort {
            plan,
            key_program,
            output_columns,
            ..
        } => {
            let processor = key_program
                .as_ref()
                .filter(|program| !program.steps.is_empty())
                .map(|program| builder.build_batch_processor(program).map(Arc::from))
                .transpose()?;
            Arc::new(SortPipelineState::new_with_processor(
                plan.clone(),
                Some(*output_columns as usize),
                plan.limit,
                context.memory_tracker(),
                SortExecutionConfig::default(),
                processor,
                metadata,
            )?)
        }
        _ => return Ok(None),
    };
    for &phase in phases {
        state.capabilities(phase)?;
    }
    Ok(Some(state))
}
