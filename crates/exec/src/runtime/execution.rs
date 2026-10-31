//! Production task execution through the canonical resumable pipeline graph.

mod output;
#[cfg(test)]
mod tests;

pub(super) enum OutputDelivery {
    Collect,
    Stream(flume::Sender<crate::pipeline::DataChunkView>),
}

use crate::pipeline::resumable::executable::{ExecutablePipelinePlan, OperatorPreparationContext};
use crate::pipeline::resumable::result::{OutputOrder, ResultBufferConfig, ResultConsumer};
use crate::pipeline::resumable::{OperatorFactoryRegistry, scheduler::SchedulerStep};
use crate::operators::source::scan::cursor::{ScanWaitRegistrar};
use crate::pipeline::resumable::result::ResultWaitRegistrar;
use crate::runtime::task_pipeline::TaskPipelineProvider;
use crate::runtime::{DefaultTaskExecutor, QueryExecutionResources, TaskMetrics, TaskResult};
use crate::trace::ExecutionTrace;
use common::protocol::{DataSink, ExecuteTask, PhysicalPlanNode};
use common::time::Instant;
use common::{Result, VeinError};
use std::num::NonZeroUsize;
use std::sync::Arc;

const DEFAULT_RESULT_BUFFER_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_TURN_BUDGET: usize = 64;

pub(super) async fn execute(
    executor: &DefaultTaskExecutor,
    task: &ExecuteTask,
    resources: Arc<QueryExecutionResources>,
    delivery: OutputDelivery,
) -> Result<TaskResult> {
    let started = Instant::now();
    resources.validate_task(task)?;
    task.plan.validate()?;
    if resources.cancellation().is_cancelled() { return Err(VeinError::cancelled()); }

    let trace = ExecutionTrace::new(
        &task.plan.root,
        task.query_id.to_string(),
        task.task_id.to_string(),
    );
    trace.log_plan();
    trace_data_flow(&task.plan.root, task, &trace);
    let memory = resources.memory_tracker().clone();

    let (consumer, producer) = result_channel(task, &resources)?;
    let provider = TaskPipelineProvider::new(
        Arc::clone(&executor.builder), task, Arc::clone(&resources), producer,
    )?;
    let registry = executor.builder.operator_factory_registry()
        .unwrap_or_else(|| Arc::new(OperatorFactoryRegistry::default()));
    let context = OperatorPreparationContext::new(Arc::clone(&resources), task.task_id.into_raw());
    let plan = ExecutablePipelinePlan::prepare_with_context(&task.plan, &registry, &provider, &context)?;
    let workers = NonZeroUsize::new(executor.builder.max_parallelism().max(1))
        .ok_or_else(|| VeinError::internal("pipeline worker count is zero"))?;
    let budget = NonZeroUsize::new(DEFAULT_TURN_BUDGET)
        .ok_or_else(|| VeinError::internal("pipeline turn budget is zero"))?;
    let driver = resources.host_driver(
        &plan, workers, budget, ScanWaitRegistrar(ResultWaitRegistrar),
    )?;

    let run_started = Instant::now();
    let (completion, drained) = match consumer {
        Some(consumer) => match tokio::try_join!(
            driver.run(workers),
            output::drain(consumer, delivery, Arc::clone(&resources)),
        ) {
            Ok(output) => output,
            Err(error) => return Err(prefer_query_failure(error, resources.query_failure())),
        },
        None => (driver.run(workers).await?, output::DrainedOutput { rows: 0, batches: Vec::new() }),
    };
    if completion != SchedulerStep::Finished {
        return Err(if completion == SchedulerStep::Cancelled {
            VeinError::cancelled()
        } else {
            VeinError::internal("resumable task ended before all pipelines completed")
        });
    }
    let run_us = run_started.elapsed().as_micros() as u64;
    let sink = provider.completion()?;
    let row_count = sink.as_ref().map_or(drained.rows, |completion| completion.rows);
    let write_receipt = sink.and_then(|completion| completion.write_receipt);
    let duration_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;

    tracing::info!(target: "vein.audit", event = "task_finished", task_id = %task.task_id,
        execution_model = "resumable_pipeline", run_us, rows = row_count,
        output_batches = drained.batches.len(), bytes_read = 0_u64,
        memory_limit_bytes = memory.limit(), memory_peak_bytes = memory.peak(),
        memory_reserved_bytes = memory.used(), spill_disk_limit_bytes = memory.spill_bytes_limit(),
        spill_disk_peak_bytes = memory.spill_bytes_peak(), spill_disk_reserved_bytes = memory.spill_bytes_used(),
        total_us = duration_ns / 1000, "task_finished");
    Ok(TaskResult {
        row_count,
        output: drained.batches,
        write_receipt,
        metrics: TaskMetrics { bytes_read: 0, duration_ns },
    })
}

fn prefer_query_failure(
    fallback: VeinError,
    query_failure: Option<Arc<VeinError>>,
) -> VeinError {
    match query_failure {
        Some(error) if !matches!(error.as_ref(), VeinError::Cancelled) => {
            VeinError::from_shared(error)
        }
        _ => fallback,
    }
}

fn result_channel(
    task: &ExecuteTask,
    resources: &Arc<QueryExecutionResources>,
) -> Result<(Option<ResultConsumer>, Option<crate::pipeline::resumable::result::ResultProducer>)> {
    let is_client = matches!(&task.plan.root.operator,
        common::protocol::PhysicalPlanOperator::Sink { sink, .. } if matches!(sink.as_ref(), DataSink::Client { .. }));
    if !is_client { return Ok((None, None)); }
    let capacity = DEFAULT_RESULT_BUFFER_BYTES.min(resources.memory_tracker().limit());
    let capacity = NonZeroUsize::new(capacity)
        .ok_or_else(|| VeinError::invalid_input("query memory budget cannot reserve result buffer metadata"))?;
    let (consumer, mut producers) = resources.result_buffer(ResultBufferConfig {
        capacity_bytes: capacity,
        max_batch_bytes: capacity,
        order: OutputOrder::Unordered,
    }, NonZeroUsize::new(1).expect("one task result producer"))?;
    let producer = producers.pop().ok_or_else(|| VeinError::internal("result buffer has no producer"))?;
    Ok((Some(consumer), Some(producer)))
}

fn trace_data_flow(node: &Arc<PhysicalPlanNode>, task: &ExecuteTask, trace: &ExecutionTrace) {
    let contract = node.operator.data_flow();
    tracing::debug!(target: "vein.audit", event = "physical_operator_data_flow",
        query_id = %task.query_id, task_id = %task.task_id, node_id = trace.node_id(node),
        operator = contract.operator, input_materialization = ?contract.input_materialization,
        output_representation = ?contract.output, output_columns = node.output_schema.fields.len(),
        "physical_operator_data_flow");
}
