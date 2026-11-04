//! Lazy canonical source binding; work planning starts after dependencies.
use super::ScanWorkQueue;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::executable::WorkerExecutionContext;
use crate::pipeline::resumable::{self, BatchProcessor, ErasedResumableOperator, OperatorCapabilities,
                                 OperatorMetadata, OrderingGuarantee, ParallelismCapability, PartitioningGuarantee};
use crate::runtime::filter::RuntimeFilterRegistry;
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use common::protocol::{DataSource, ExecuteTask, extension::OperatorNodeId, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};
use std::any::Any;
use std::sync::{Arc, Mutex};

pub(super) struct ScanPipelineBinding {
    builder: Arc<dyn ExecutorBuilder>,
    source: Arc<DataSource>,
    task: ExecuteTask,
    scope: Arc<QueryExecutionResources>,
    target: Option<(Arc<RuntimeFilterRegistry>, OperatorNodeId)>,
    queue: Mutex<Option<Arc<ScanWorkQueue>>>,
    metadata: Arc<OperatorMetadata>,
    processor: Option<Arc<dyn BatchProcessor>>,
}

impl ScanPipelineBinding {
    pub(super) fn new(
        builder: Arc<dyn ExecutorBuilder>, source: Arc<DataSource>, task: &ExecuteTask,
        scope: Arc<QueryExecutionResources>, target: Option<(Arc<RuntimeFilterRegistry>, OperatorNodeId)>,
        metadata: Arc<OperatorMetadata>, processor: Option<Arc<dyn BatchProcessor>>,
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        scope.validate_task(task)?;
        if metadata.role != resumable::OperatorRole::Source || !metadata.children.is_empty() {
            return Err(VeinError::invalid_input("scan binding requires childless source metadata"));
        }
        Ok(Arc::new(Self {
            builder,
            source,
            task: task.clone(),
            scope,
            target,
            queue: Mutex::new(None),
            metadata,
            processor,
        }))
    }

    fn queue(&self) -> Result<Arc<ScanWorkQueue>> {
        let mut queue = self.queue.lock()
            .map_err(|_| VeinError::internal("scan pipeline binding poisoned"))?;
        if let Some(queue) = queue.as_ref() { return Ok(Arc::clone(queue)); }
        let filters = self.target.as_ref()
            .map(|(registry, scan)| registry.filters_for(*scan))
            .transpose()?.flatten();
        let prepared = ScanWorkQueue::prepare(
            Arc::clone(&self.builder), &self.source, &self.task, Arc::clone(&self.scope), filters,
        )?;
        *queue = Some(Arc::clone(&prepared));
        Ok(prepared)
    }
}

impl PipelineOperatorState for ScanPipelineBinding {
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities> {
        validate_phase(phase)?;
        Ok(OperatorCapabilities::new(vec![], OrderingGuarantee::Unknown,
                                     PartitioningGuarantee::Unknown, ParallelismCapability::Independent))
    }

    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>> {
        validate_phase(phase)?;
        let queue = self.queue()?;
        let stage = match &self.processor {
            Some(processor) => queue.stage().with_processor(processor.fork()?),
            None => queue.stage(),
        };
        resumable::erase_operator(stage, &self.metadata, phase)
    }

    fn create_stage_for_worker(
        &self,
        phase: PipelinePhase,
        worker: WorkerExecutionContext,
    ) -> Result<Box<dyn ErasedResumableOperator>> {
        validate_phase(phase)?;
        let queue = self.queue()?;
        let readers = worker.share_count(self.builder.max_parallelism().max(1));
        let stage = match &self.processor {
            Some(processor) => queue.stage_for_readers(readers).with_processor(processor.fork()?),
            None => queue.stage_for_readers(readers),
        };
        resumable::erase_operator(stage, &self.metadata, phase)
    }

    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()> {
        validate_phase(phase)?;
        local.downcast::<()>().map(|_| ())
            .map_err(|_| VeinError::internal("invalid completed scan local state"))
    }
}

fn validate_phase(phase: PipelinePhase) -> Result<()> {
    if phase == PipelinePhase::Source { Ok(()) } else { Err(VeinError::invalid_input("scan binding only supports the source phase")) }
}

#[cfg(test)]
mod tests;
