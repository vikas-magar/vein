use std::sync::Arc;

use crate::operators::source::scan::ScanWorkerState;
use crate::operators::transform::limit::resumable::LimitPipelineState;
use crate::pipeline::resumable::{BatchProcessor, BatchProcessorState, OperatorInputPort,
                                 OperatorMetadata, executable::{OperatorPreparationContext, PipelineOperatorState}};
use crate::pipeline::Source;
use crate::runtime::ExecutorBuilder;
use crate::runtime::filter::{RuntimeFilterDecisionPolicy, RuntimeFilterFactory, RuntimeFilterSet};
use common::Result;
use common::identifiers::TaskId;
use common::protocol::{DataSink, DataSource, ExpressionProgram, PhysicalPlanNode, PhysicalPlanOperator,
                       pipeline_graph::PipelinePhase};
use common::statistics::QueryStatisticsContext;
use error::VeinError;
use functions::FunctionRegistry;
use types::ColumnId;

use super::{DefaultExecutorBuilder, resumable};
use crate::factory::scan_partition::partition_source;

#[async_trait::async_trait]
impl ExecutorBuilder for DefaultExecutorBuilder {
    fn prepare_pipeline_operator(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        let transform = PipelinePhase::Transform(OperatorInputPort::new(0));
        match &node.operator {
            PhysicalPlanOperator::Transform { program, .. } => {
                if phases != [transform] {
                    return Err(VeinError::invalid_input("expression transform requested an unsupported phase"));
                }
                let processor: Arc<dyn BatchProcessor> = Arc::from(self.build_batch_processor(program)?);
                Ok(Arc::new(BatchProcessorState::new(metadata, processor)?))
            }
            PhysicalPlanOperator::Limit { spec, .. } => {
                if phases != [transform] {
                    return Err(VeinError::invalid_input("LIMIT requested an unsupported phase"));
                }
                Ok(Arc::new(LimitPipelineState::new(*spec, metadata)?))
            }
            PhysicalPlanOperator::Join { .. } => Err(VeinError::planning(
                "resumable join preparation requires query-scoped resources", None)),
            _ => Err(VeinError::unsupported(format!(
                "resumable phases are not yet provided for '{}'", node.operator.data_flow().operator), None)),
        }
    }

    fn prepare_pipeline_operator_with_context(
        &self, node: &Arc<PhysicalPlanNode>, metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase], context: &OperatorPreparationContext,
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        if let Some(state) = resumable::prepare(self, node, Arc::clone(&metadata), phases, context)? {
            return Ok(state);
        }
        if let PhysicalPlanOperator::Join { probe, plan, .. } = &node.operator {
            let residual: Option<Arc<dyn BatchProcessor>> = plan.residual.as_ref()
                .map(|residual| self.build_batch_processor(&residual.program).map(Arc::from)).transpose()?;
            let runtime_filters = crate::operators::join::hash_join::resumable::JoinRuntimeFilterPublication::prepare(
                self, probe, plan, context, metadata.node, node.operator.data_flow().operator,
            )?;
            let state = match runtime_filters {
                Some(filters) => crate::operators::join::hash_join::resumable::JoinPipelineState::new_with_runtime_filters(
                    plan.clone(), metadata, context.memory_tracker(), residual, Some(filters),
                )?,
                None => crate::operators::join::hash_join::resumable::JoinPipelineState::new(
                    plan.clone(), metadata, context.memory_tracker(), residual,
                )?,
            };
            return Ok(Arc::new(state));
        }
        self.prepare_pipeline_operator(node, metadata, phases)
    }

    fn build_batch_processor(&self, program: &Arc<ExpressionProgram>)
                             -> Result<Box<dyn crate::pipeline::resumable::BatchProcessor>> {
        Ok(Box::new(crate::expression::executor::ExpressionProcessor::new(
            Arc::clone(program), Arc::clone(&self.expression_kernels), Arc::clone(&self.registry),
        )))
    }

    fn function_registry(&self) -> Option<Arc<FunctionRegistry>> {
        Some(Arc::clone(&self.registry))
    }

    fn partition_scan_source(
        &self,
        source: &DataSource,
        max_parallelism: usize,
    ) -> Result<Vec<DataSource>> {
        partition_source(source, &self.scan_providers, &self.metadata_store, max_parallelism, None)
    }

    fn partition_scan_source_with_runtime_filters(
        &self,
        source: &DataSource,
        max_parallelism: usize,
        runtime_filters: Option<&RuntimeFilterSet>,
    ) -> Result<Vec<DataSource>> {
        partition_source(
            source,
            &self.scan_providers,
            &self.metadata_store,
            max_parallelism,
            runtime_filters,
        )
    }

    fn build_source(
        &self,
        source: &DataSource,
        _task_id: TaskId,
        _attempt: u32,
    ) -> Result<Box<dyn Source>> {
        self.build_source_inner(source, &RuntimeFilterSet::empty(), None, Arc::default())
    }

    fn build_source_with_runtime_filters(
        &self,
        source: &DataSource,
        _task_id: TaskId,
        _attempt: u32,
        filters: &RuntimeFilterSet,
    ) -> Result<Box<dyn Source>> {
        self.build_source_inner(source, filters, None, Arc::default())
    }

    fn build_source_with_query_context(
        &self,
        source: &DataSource,
        _task_id: TaskId,
        _attempt: u32,
        runtime_filters: Option<&RuntimeFilterSet>,
        query_statistics: Option<Arc<QueryStatisticsContext>>,
        worker_state: Arc<ScanWorkerState>,
    ) -> Result<Box<dyn Source>> {
        self.build_source_inner(
            source,
            runtime_filters.unwrap_or(&RuntimeFilterSet::empty()),
            query_statistics,
            worker_state,
        )
    }

    fn supports_runtime_filter_pushdown(&self, source: &DataSource, columns: &[ColumnId]) -> bool {
        let DataSource::File(scan) = source else {
            return false;
        };
        self.scan_providers.resolve(&scan.data_file_format).is_ok_and(|provider| {
            provider.supports_runtime_filter_pushdown(scan, columns)
        })
    }

    fn runtime_filter_factory(&self) -> Option<Arc<dyn RuntimeFilterFactory>> {
        Some(Arc::clone(&self.runtime_filter_factory))
    }

    fn runtime_filter_decision_policy(&self) -> Arc<dyn RuntimeFilterDecisionPolicy> {
        Arc::clone(&self.runtime_filter_policy)
    }

    fn build_resumable_sink(
        &self,
        sink: &DataSink,
    ) -> Result<Box<dyn crate::operators::sink::ResumableSinkKernel>> {
        self.build_resumable_sink_kernel(sink)
    }
}
