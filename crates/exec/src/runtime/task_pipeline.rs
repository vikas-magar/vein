use crate::operators::sink::{ResumableSinkKernel, SinkCompletion, SinkPipelineState};
use crate::operators::source::scan::cursor::ScanPipelineProvider;
use crate::pipeline::resumable::OperatorMetadata;
use crate::pipeline::resumable::result::ResultPipelineState;
use crate::pipeline::resumable::executable::{
    OperatorPreparationContext, PipelineOperatorProvider, PipelineOperatorState,
};
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use common::protocol::{DataSink, ExecuteTask, PhysicalPlanNode, PhysicalPlanOperator};
use common::protocol::pipeline_graph::PipelinePhase;
use common::{Result, VeinError};
use std::sync::{Arc, Mutex, OnceLock};
use crate::pipeline::resumable::result::ResultProducer;

/// Binds generic scan stages and the task's one resumable terminal sink.
pub(super) struct TaskPipelineProvider {
    builder: Arc<dyn ExecutorBuilder>,
    scans: ScanPipelineProvider,
    sink: Arc<DataSink>,
    result_producer: Mutex<Option<ResultProducer>>,
    result_state: OnceLock<Arc<ResultPipelineState>>,
    sink_state: OnceLock<Arc<SinkPipelineState<Box<dyn ResumableSinkKernel>>>>,
}

impl TaskPipelineProvider {
    pub(super) fn new(
        builder: Arc<dyn ExecutorBuilder>, task: &ExecuteTask,
        resources: Arc<QueryExecutionResources>, result_producer: Option<ResultProducer>,
    ) -> Result<Self> {
        resources.validate_task(task)?;
        let PhysicalPlanOperator::Sink { sink, .. } = &task.plan.root.operator else {
            return Err(VeinError::planning("physical plan root must be a sink", None));
        };
        let is_client = matches!(sink.as_ref(), DataSink::Client { .. });
        if is_client != result_producer.is_some() {
            return Err(VeinError::invalid_input("client sink and result producer must be configured together"));
        }
        let scans = ScanPipelineProvider::new(Arc::clone(&builder), task, resources)?;
        Ok(Self { builder, scans, sink: Arc::clone(sink),
            result_producer: Mutex::new(result_producer), result_state: OnceLock::new(),
            sink_state: OnceLock::new() })
    }

    pub(super) fn completion(&self) -> Result<Option<SinkCompletion>> {
        self.sink_state.get().map(|state| state.completion()).transpose().map(Option::flatten)
    }

    fn prepare_sink(&self, metadata: Arc<OperatorMetadata>,
                    phases: &[PipelinePhase]) -> Result<Arc<dyn PipelineOperatorState>> {
        if phases != [PipelinePhase::Sink(crate::pipeline::resumable::OperatorInputPort::new(0))] {
            return Err(VeinError::invalid_input("task terminal sink requested an unsupported phase"));
        }
        let state: Arc<dyn PipelineOperatorState> = match self.sink.as_ref() {
            DataSink::Client { .. } => {
                if let Some(state) = self.result_state.get() {
                    return Ok(Arc::clone(state) as Arc<dyn PipelineOperatorState>);
                }
                let producer = self.result_producer.lock()
                    .map_err(|_| VeinError::internal("task result producer mutex poisoned"))?
                    .take().ok_or_else(|| VeinError::internal("task result producer is unavailable"))?;
                let state = Arc::new(ResultPipelineState::new(producer, metadata)?);
                self.result_state.set(Arc::clone(&state))
                    .map_err(|_| VeinError::internal("task result state was prepared more than once"))?;
                state
            }
            sink => {
                if let Some(state) = self.sink_state.get() { return Ok(Arc::clone(state) as Arc<dyn PipelineOperatorState>); }
                let kernel = self.builder.build_resumable_sink(sink)?;
                let state = Arc::new(SinkPipelineState::new(kernel, metadata)?);
                self.sink_state.set(Arc::clone(&state))
                    .map_err(|_| VeinError::internal("task sink state was prepared more than once"))?;
                state
            }
        };
        Ok(state)
    }
}

impl PipelineOperatorProvider for TaskPipelineProvider {
    fn prepare(&self, node: &Arc<PhysicalPlanNode>, metadata: Arc<OperatorMetadata>,
               phases: &[PipelinePhase]) -> Result<Arc<dyn PipelineOperatorState>> {
        if matches!(&node.operator, PhysicalPlanOperator::Sink { .. }) {
            return self.prepare_sink(metadata, phases);
        }
        self.scans.prepare(node, metadata, phases)
    }

    fn prepare_with_context(&self, node: &Arc<PhysicalPlanNode>, metadata: Arc<OperatorMetadata>,
                            phases: &[PipelinePhase], context: &OperatorPreparationContext)
                            -> Result<Arc<dyn PipelineOperatorState>> {
        if matches!(&node.operator, PhysicalPlanOperator::Sink { .. }) {
            return self.prepare_sink(metadata, phases);
        }
        self.scans.prepare_with_context(node, metadata, phases, context)
    }
}
