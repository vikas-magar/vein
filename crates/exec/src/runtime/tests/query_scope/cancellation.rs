use super::*;
use std::future::Future;
use std::task::Context;

struct PendingSource {
    calls: Arc<AtomicUsize>,
    started: Arc<tokio::sync::Notify>,
}
impl Source for PendingSource {
    fn into_cursor(self: Box<Self>) -> Result<crate::operators::source::scan::ScanCursor<'static>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        Ok(Box::pin(futures::stream::pending()))
    }
}
struct IoBuilder {
    inner: MemoryFeedBuilder,
    calls: Arc<AtomicUsize>,
    started: Arc<tokio::sync::Notify>,
}
impl ExecutorBuilder for IoBuilder {
    fn build_batch_processor(
        &self,
        program: &Arc<ExpressionProgram>,
    ) -> Result<Box<dyn crate::pipeline::resumable::BatchProcessor>> {
        self.inner.build_batch_processor(program)
    }

    fn build_source(&self, _: &DataSource, _: TaskId, _: u32) -> Result<Box<dyn Source>> {
        Ok(Box::new(PendingSource {
            calls: Arc::clone(&self.calls),
            started: Arc::clone(&self.started),
        }))
    }
    fn build_resumable_sink(
        &self,
        sink: &DataSink,
    ) -> Result<Box<dyn crate::operators::sink::ResumableSinkKernel>> {
        self.inner.build_resumable_sink(sink)
    }
}

#[tokio::test]
async fn root_cancellation_interrupts_a_source_that_never_publishes_a_batch() {
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let executor = DefaultTaskExecutor::new(Arc::new(IoBuilder {
        inner: MemoryFeedBuilder::new(),
        calls: Arc::clone(&calls),
        started: Arc::clone(&started),
    }));
    let task = task();
    let resources = executor
        .create_query_resources(&task, CancellationToken::new())
        .unwrap();
    let mut execution = Box::pin(executor.execute_with_resources(&task, Arc::clone(&resources)));
    tokio::select! {
        _ = started.notified() => {}
        result = &mut execution => panic!("pending source returned early: {result:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    resources.cancel();
    assert!(matches!(
        execution.await,
        Err(VeinError::Cancelled)
    ));
}

#[tokio::test]
async fn cancellation_interrupts_checkpoint_replay_blocked_on_result_delivery() {
    let (executor, mut task, resources) = scoped_task();
    let input_id = common::identifiers::IntermediateSourceId::new();
    let schema = int64_schema();
    let (_input_registration, _) = super::super::checkpoint_resumable::register_input(
        &resources, input_id, vec![2, 4],
    ).await;
    task.plan = plan_with_input(
        &task,
        super::super::checkpoint_resumable::source_node(&schema, input_id),
    );
    let checkpoint = executor
        .execute_to_checkpoint_with_resources(&task, Arc::clone(&resources))
        .await
        .unwrap();
    let source_id = common::identifiers::IntermediateSourceId::new();
    let _registration = resources
        .register_intermediate_source(source_id, checkpoint.relation)
        .unwrap();
    let schema = int64_schema();
    let input = plan_node(
        Arc::clone(&schema),
        PhysicalPlanOperator::Pipeline {
            source: Arc::new(DataSource::Intermediate(source_id)),
            input_schema: schema,
            program: Arc::new(ExpressionProgram::empty()),
        },
    );
    task.plan = plan_with_input(&task, input);
    let (sender, _receiver) = flume::bounded(0);
    let mut execution = Box::pin(executor.execute_streaming_with_resources(
        &task, sender, Arc::clone(&resources),
    ));
    let waker = futures::task::noop_waker();
    assert!(execution.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
    resources.cancel();
    assert!(matches!(execution.await, Err(VeinError::Cancelled)));
}
