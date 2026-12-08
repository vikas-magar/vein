use super::super::execution::stage::Action::*;
use super::{Notifications, Waits, budget, finish, one};
use crate::memory::{ExecutionResourceLimits, QueryMemoryTracker};
use crate::pipeline::resumable::result::{
    Admission, OutputOrder, ResultBufferConfig, result_batch_footprint, result_buffer,
};
use crate::pipeline::resumable::scheduler::{PipelineScheduler, SchedulerStep};
use crate::pipeline::test_support::dense_view;
use crate::runtime::QueryExecutionResources;
use crate::spill::{LocalSpillStorageFactory, SpillStorageFactory};
use arrow::array::{ArrayRef, Int64Array};
use common::cancellation::CancellationToken;
use common::identifiers::{QueryId, RequestId, StageId, TaskId};
use common::protocol::{ExecuteTask, ExecutionMode, PhysicalPlan};
use common::statistics::QueryStatisticsContext;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::Waker;

#[test]
fn scheduler_turns_and_resource_wakes_update_shared_query_metrics() {
    let (plan, _) = super::prepared(vec![vec![Block(1), Finish], vec![Need, AcceptEof, Finish]]);
    let statistics = Arc::new(QueryStatisticsContext::new([]));
    let query_id = QueryId::new();
    let task = ExecuteTask {
        request_id: RequestId::new(),
        query_id,
        task_id: TaskId::new(),
        stage_id: StageId::new(),
        attempt: 0,
        mode: ExecutionMode::Batch,
        plan: PhysicalPlan {
            root: Arc::clone(&plan.graph().pipelines()[0].sink.node),
        },
        statistics_context: Some(Arc::clone(&statistics)),
    };
    let scope = Arc::new(
        QueryExecutionResources::new(
            &task,
            ExecutionResourceLimits::default(),
            CancellationToken::new(),
            LocalSpillStorageFactory.create_for_query().unwrap(),
        )
            .unwrap(),
    );
    let notifications = Arc::new(Notifications::default());
    let waits = Waits::default();
    let scheduler = PipelineScheduler::new(
        &plan,
        one(),
        waits.clone(),
        Waker::from(Arc::clone(&notifications)),
    );
    scheduler.bind_query(&scope).unwrap();

    assert_eq!(
        scheduler.run_next(budget()).unwrap(),
        SchedulerStep::Progress
    );
    assert_eq!(scheduler.run_next(budget()).unwrap(), SchedulerStep::Idle);
    waits.wake(0);
    finish(&scheduler);

    let snapshot = scope.telemetry().snapshot();
    assert!(snapshot.turns >= 2);
    assert_eq!(snapshot.waits, 1);
    assert_eq!(snapshot.external_blocks, 1);
    assert_eq!(snapshot.wakes, 1);
    assert!(statistics.operator_statistics().iter().any(|operator| {
        operator.operator == "resumable_operator"
            && operator
            .metrics
            .get("resumable_stage_steps")
            .copied()
            .unwrap_or(0)
            > 0
            && operator
            .metrics
            .get("resumable_blocks_external")
            .copied()
            .unwrap_or(0)
            == 1
            && operator
            .metrics
            .get("resumable_stage_wakes")
            .copied()
            .unwrap_or(0)
            == 1
    }));

    let view = dense_view(vec![Arc::new(Int64Array::from(vec![8])) as ArrayRef]);
    let batch_bytes = result_batch_footprint(&view).unwrap();
    let (mut consumer, mut producers) = result_buffer(
        ResultBufferConfig {
            capacity_bytes: NonZeroUsize::new(batch_bytes * 2).unwrap(),
            max_batch_bytes: NonZeroUsize::new(batch_bytes).unwrap(),
            order: OutputOrder::Unordered,
        },
        NonZeroUsize::new(1).unwrap(),
        QueryMemoryTracker::unlimited(CancellationToken::new()),
    )
        .unwrap();
    consumer.bind_query(Arc::clone(&scope)).unwrap();
    let permit = match producers[0].try_acquire().unwrap() {
        Admission::Ready(permit) => permit,
        Admission::Blocked(_) => panic!("empty result buffer must admit output"),
    };
    permit.prepare(view).unwrap().publish().unwrap();

    let queued = scope.telemetry().snapshot();
    assert_eq!(queued.result_buffer_reserved_bytes, 0);
    assert!(queued.result_buffer_retained_bytes > 0);
    assert_eq!(queued.result_buffer_queued_batches, 1);
    assert!(queued.result_buffer_peak_retained_bytes > 0);
    assert_eq!(queued.result_buffer_peak_queued_batches, 1);

    let _batch = match consumer.try_fetch().unwrap() {
        crate::pipeline::resumable::result::FetchResult::Batch(batch) => batch,
        _ => panic!("published view must be available"),
    };
    let fetched = scope.telemetry().snapshot();
    assert_eq!(fetched.result_buffer_retained_bytes, 0);
    assert_eq!(fetched.result_buffer_queued_batches, 0);
    assert!(fetched.result_buffer_peak_retained_bytes >= queued.result_buffer_retained_bytes);
}
