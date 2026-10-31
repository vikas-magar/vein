use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::Waker;

use common::protocol::{DataSink, ExecuteTask, PhysicalPlanOperator};
use common::time::Instant;
use common::{Result, VeinError};

use crate::pipeline::resumable::executable::{
    ExecutablePipelinePlan, OperatorPreparationContext,
};
use crate::operators::source::scan::cursor::ScanWaitRegistrar;
use crate::pipeline::resumable::scheduler::{SchedulerStep, WaitRegistrar};
use crate::pipeline::resumable::{ErasedWaitReason, OperatorFactoryRegistry};
use crate::runtime::checkpoint::{
    CheckpointPipelineProvider, CheckpointTaskResult, IntermediateRelation,
};
use crate::runtime::{DefaultTaskExecutor, QueryExecutionResources, TaskMetrics};

const TURN_BUDGET: usize = 64;

struct UnexpectedWait;

impl WaitRegistrar for UnexpectedWait {
    type Registration = ();

    fn register(&self, _: ErasedWaitReason, _: Waker) -> Result<Self::Registration> {
        Err(VeinError::unsupported(
            "checkpoint pipeline requested an unregistered wait resource",
            None,
        ))
    }
}

pub(super) async fn execute(
    executor: &DefaultTaskExecutor,
    task: &ExecuteTask,
    resources: Arc<QueryExecutionResources>,
) -> Result<CheckpointTaskResult> {
    let started = Instant::now();
    resources.validate_task(task)?;
    task.plan.validate()?;
    let schema = client_schema(task)?;
    let relation = IntermediateRelation::new(Arc::new(schema.to_arrow()),
                                             resources.memory_tracker().clone());
    let provider = CheckpointPipelineProvider::new(
        Arc::clone(&executor.builder), task, Arc::clone(&resources), relation.clone(),
    )?;
    let registry = executor.builder.operator_factory_registry()
        .unwrap_or_else(|| Arc::new(OperatorFactoryRegistry::default()));
    let context = OperatorPreparationContext::new(
        Arc::clone(&resources), task.task_id.into_raw(),
    );
    let plan = ExecutablePipelinePlan::prepare_with_context(
        &task.plan, &registry, &provider, &context,
    )?;
    let workers = NonZeroUsize::new(executor.builder.max_parallelism().max(1))
        .expect("worker count is clamped to one");
    let budget = NonZeroUsize::new(TURN_BUDGET).expect("turn budget is non-zero");
    let driver = resources.host_driver(
        &plan, workers, budget, ScanWaitRegistrar(UnexpectedWait),
    )?;
    let completion = driver.run(workers).await?;
    if completion != SchedulerStep::Finished {
        return Err(match completion {
            SchedulerStep::Cancelled => VeinError::cancelled(),
            _ => VeinError::internal("checkpoint pipeline stopped before completion"),
        });
    }
    let row_count = relation.row_count()?;
    Ok(CheckpointTaskResult {
        relation,
        row_count,
        // Scan byte accounting is not exposed by the resumable scan contract yet.
        metrics: TaskMetrics { bytes_read: 0, duration_ns: started.elapsed().as_nanos() as u64 },
    })
}

fn client_schema(task: &ExecuteTask) -> Result<&types::VeinSchemaRef> {
    let PhysicalPlanOperator::Sink { sink, .. } = &task.plan.root.operator else {
        return Err(VeinError::planning("checkpoint task requires a root sink", None));
    };
    let DataSink::Client { schema } = sink.as_ref() else {
        return Err(VeinError::planning("checkpoint output requires a client-result task", None));
    };
    Ok(schema)
}
