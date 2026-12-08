use super::input::MemoryFeedBuilder;
use super::*;
use crate::operators::source::scan::cursor::ScanCursor;
use futures::StreamExt;

pub(in crate::runtime::tests) struct SourceStartGate {
    started: AtomicUsize,
    changed: tokio::sync::Notify,
}

impl SourceStartGate {
    fn new() -> Self {
        Self {
            started: AtomicUsize::new(0),
            changed: tokio::sync::Notify::new(),
        }
    }

    fn source_started(&self) {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.changed.notify_one();
    }

    pub(in crate::runtime::tests) async fn wait_for(&self, expected: usize) {
        loop {
            let changed = self.changed.notified();
            if self.started.load(Ordering::SeqCst) >= expected {
                return;
            }
            changed.await;
        }
    }
}

/// Supplies one array-backed view for each synthetic file in a scan.
pub(in crate::runtime::tests) struct MultiFileFeedBuilder {
    inner: crate::factory::DefaultExecutorBuilder,
    pub(in crate::runtime::tests) source_arrays: Arc<Mutex<Vec<Arc<arrow::array::Int64Array>>>>,
    pub(in crate::runtime::tests) active_sources: Arc<std::sync::atomic::AtomicUsize>,
    pub(in crate::runtime::tests) peak_sources: Arc<std::sync::atomic::AtomicUsize>,
    started_sources: Arc<std::sync::atomic::AtomicUsize>,
    start_barrier: Arc<tokio::sync::Barrier>,
    source_gate: Option<Arc<SourceStartGate>>,
}

impl MultiFileFeedBuilder {
    pub(in crate::runtime::tests) fn new() -> Self {
        Self::with_source_gate(None)
    }

    pub(in crate::runtime::tests) fn with_blocked_sources() -> (Self, Arc<SourceStartGate>) {
        let gate = Arc::new(SourceStartGate::new());
        (Self::with_source_gate(Some(Arc::clone(&gate))), gate)
    }

    fn with_source_gate(source_gate: Option<Arc<SourceStartGate>>) -> Self {
        Self {
            inner: crate::factory::DefaultExecutorBuilder::new(Arc::new(
                functions::FunctionRegistry::with_builtins(),
            )),
            source_arrays: Arc::new(Mutex::new(Vec::new())),
            active_sources: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            peak_sources: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            started_sources: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            start_barrier: Arc::new(tokio::sync::Barrier::new(2)),
            source_gate,
        }
    }
}

pub(in crate::runtime::tests) struct ActiveSourceGuard(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for ActiveSourceGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(in crate::runtime::tests) struct TrackedFileSource {
    view: Option<DataChunkView>,
    active_sources: Arc<std::sync::atomic::AtomicUsize>,
    peak_sources: Arc<std::sync::atomic::AtomicUsize>,
    started_sources: Arc<std::sync::atomic::AtomicUsize>,
    start_barrier: Arc<tokio::sync::Barrier>,
    source_gate: Option<Arc<SourceStartGate>>,
}

impl Source for TrackedFileSource {
    fn into_cursor(mut self: Box<Self>) -> Result<ScanCursor<'static>> {
        let view = self
            .view
            .take()
            .ok_or_else(|| VeinError::internal("synthetic source view already consumed"))?;
        let active_sources = Arc::clone(&self.active_sources);
        let peak_sources = Arc::clone(&self.peak_sources);
        let started_sources = Arc::clone(&self.started_sources);
        let start_barrier = Arc::clone(&self.start_barrier);
        let source_gate = self.source_gate.as_ref().map(Arc::clone);
        Ok(futures::stream::once(async move {
            let active = active_sources.fetch_add(1, Ordering::Relaxed) + 1;
            peak_sources.fetch_max(active, Ordering::Relaxed);
            let _active = ActiveSourceGuard(active_sources);
            if started_sources.fetch_add(1, Ordering::Relaxed) < 2 {
                tokio::time::timeout(std::time::Duration::from_secs(1), start_barrier.wait())
                    .await
                    .map_err(|_| VeinError::internal("scan did not start two readers concurrently"))?;
            }
            if let Some(source_gate) = source_gate {
                source_gate.source_started();
                futures::future::pending::<()>().await;
            }
            Ok(view)
        })
            .boxed())
    }
}

impl ExecutorBuilder for MultiFileFeedBuilder {
    fn max_parallelism(&self) -> usize {
        2
    }

    fn build_source(
        &self,
        source: &DataSource,
        task_id: TaskId,
        attempt: u32,
    ) -> Result<Box<dyn Source>> {
        let DataSource::File(scan) = source else {
            return self.inner.build_source(source, task_id, attempt);
        };
        let file = scan
            .files
            .first()
            .ok_or_else(|| VeinError::internal("synthetic scan source has no file"))?;
        let value = file
            .strip_suffix(".parquet")
            .and_then(|value| value.parse::<i64>().ok())
            .ok_or_else(|| VeinError::internal("synthetic scan file has an invalid value"))?;
        let values = Arc::new(arrow::array::Int64Array::from(vec![value]));
        self.source_arrays
            .lock()
            .map_err(|_| VeinError::internal("test source array mutex poisoned"))?
            .push(Arc::clone(&values));
        let array: arrow::array::ArrayRef = values;
        let view = DataChunkView::from_dense_arrays(vec![array])?;
        Ok(Box::new(TrackedFileSource {
            view: Some(view),
            active_sources: Arc::clone(&self.active_sources),
            peak_sources: Arc::clone(&self.peak_sources),
            started_sources: Arc::clone(&self.started_sources),
            start_barrier: Arc::clone(&self.start_barrier),
            source_gate: self.source_gate.as_ref().map(Arc::clone),
        }))
    }

    fn build_resumable_sink(
        &self,
        sink: &DataSink,
    ) -> Result<Box<dyn crate::operators::sink::ResumableSinkKernel>> {
        self.inner.build_resumable_sink(sink)
    }

    fn build_batch_processor(
        &self,
        program: &Arc<ExpressionProgram>,
    ) -> Result<Box<dyn crate::pipeline::resumable::BatchProcessor>> {
        self.inner.build_batch_processor(program)
    }

    fn prepare_pipeline_operator_with_context(
        &self,
        node: &Arc<common::protocol::PhysicalPlanNode>,
        metadata: Arc<crate::pipeline::resumable::OperatorMetadata>,
        phases: &[common::protocol::pipeline_graph::PipelinePhase],
        context: &crate::pipeline::resumable::executable::OperatorPreparationContext,
    ) -> Result<Arc<dyn crate::pipeline::resumable::executable::PipelineOperatorState>> {
        self.inner
            .prepare_pipeline_operator_with_context(node, metadata, phases, context)
    }
}

pub(in crate::runtime::tests) fn runner() -> DefaultTaskExecutor {
    DefaultTaskExecutor::new(Arc::new(MemoryFeedBuilder::new()))
}

pub(in crate::runtime::tests) fn runner_with_values(values: Vec<i64>) -> DefaultTaskExecutor {
    DefaultTaskExecutor::new(Arc::new(MemoryFeedBuilder::with_values(values)))
}
