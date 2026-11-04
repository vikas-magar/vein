mod snapshot;
pub use snapshot::QueryTelemetrySnapshot;

use crate::pipeline::resumable::{WaitCategory, result::ResultBufferMetrics};
use common::identifiers::QueryId;
use common::statistics::{OperatorCounter, OperatorStatisticsIdentity, QueryStatisticsContext};
use common::time::Instant;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// Query-scoped telemetry backed by the existing operator statistics registry.
pub struct QueryExecutionTelemetry {
    turns: OperatorCounter,
    yields: OperatorCounter,
    waits: OperatorCounter,
    blocks: [OperatorCounter; 5],
    wakes: OperatorCounter,
    compute_ns: OperatorCounter,
    io_wait_ns: OperatorCounter,
    capacity_wait_ns: OperatorCounter,
    consumer_wait_ns: OperatorCounter,
    external_wait_ns: OperatorCounter,
    other_wait_ns: OperatorCounter,
    encoding_ns: OperatorCounter,
    transport_ns: OperatorCounter,
    output_materialized_buffer_bytes: OperatorCounter,
    terminal_reported: OnceLock<()>,
    consumer_wait_started: Mutex<Option<Instant>>,
    result_reserved_bytes: AtomicUsize,
    result_retained_bytes: AtomicUsize,
    result_pending_batches: AtomicUsize,
    result_queued_batches: AtomicUsize,
    result_retained_arrays: AtomicUsize,
    peak_result_reserved_bytes: AtomicUsize,
    peak_result_retained_bytes: AtomicUsize,
    peak_result_queued_batches: AtomicUsize,
}

impl QueryExecutionTelemetry {
    pub(super) fn new(context: &QueryStatisticsContext, query: QueryId) -> Self {
        let handle = context.register_operator(
            OperatorStatisticsIdentity {
                node_id: u32::MAX,
                task_id: query.into_raw(),
            },
            "query_execution",
        );
        Self {
            turns: handle.register_counter("resumable_turns"),
            yields: handle.register_counter("resumable_yields"),
            waits: handle.register_counter("resumable_waits"),
            blocks: [
                handle.register_counter("wait_blocks_io"),
                handle.register_counter("wait_blocks_result_capacity"),
                handle.register_counter("wait_blocks_consumer"),
                handle.register_counter("wait_blocks_external"),
                handle.register_counter("wait_blocks_other"),
            ],
            wakes: handle.register_counter("resumable_wakes"),
            compute_ns: handle.register_counter("synchronous_compute_ns"),
            io_wait_ns: handle.register_counter("io_wait_ns"),
            capacity_wait_ns: handle.register_counter("result_capacity_wait_ns"),
            consumer_wait_ns: handle.register_counter("consumer_wait_ns"),
            external_wait_ns: handle.register_counter("external_wait_ns"),
            other_wait_ns: handle.register_counter("other_wait_ns"),
            encoding_ns: handle.register_counter("result_encoding_ns"),
            transport_ns: handle.register_counter("result_transport_ns"),
            output_materialized_buffer_bytes: handle.register_counter("output_materialized_buffer_bytes"),
            terminal_reported: OnceLock::new(),
            consumer_wait_started: Mutex::new(None),
            result_reserved_bytes: AtomicUsize::new(0),
            result_retained_bytes: AtomicUsize::new(0),
            result_pending_batches: AtomicUsize::new(0),
            result_queued_batches: AtomicUsize::new(0),
            result_retained_arrays: AtomicUsize::new(0),
            peak_result_reserved_bytes: AtomicUsize::new(0),
            peak_result_retained_bytes: AtomicUsize::new(0),
            peak_result_queued_batches: AtomicUsize::new(0),
        }
    }

    /// Records one bounded execution turn and its synchronous work duration.
    pub fn record_turn(&self, compute_ns: u64, yielded: bool) {
        self.turns.add(1);
        self.compute_ns.add(compute_ns);
        if yielded {
            self.yields.add(1);
        }
    }

    /// Records a completed wait interval, including one wait event.
    pub fn record_wait(&self, category: WaitCategory, elapsed_ns: u64) {
        self.waits.add(1);
        self.blocks[category.index()].add(1);
        self.record_wait_duration(category, elapsed_ns);
    }

    /// Records a scheduler block before its readiness subscription is armed.
    pub fn record_block(&self, category: WaitCategory) {
        self.waits.add(1);
        self.blocks[category.index()].add(1);
    }
    /// Adds a wait duration without incrementing the wait-event count.
    pub fn record_wait_duration(&self, category: WaitCategory, elapsed_ns: u64) {
        self.wait_counter(category).add(elapsed_ns);
    }
    /// Records a scheduler wake after a resource became ready.
    pub fn record_wake(&self) {
        self.wakes.add(1);
    }
    /// Starts measuring time while the query cursor has no result available.
    pub fn begin_consumer_wait(&self) {
        let mut started = self
            .consumer_wait_started
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        started.get_or_insert_with(Instant::now);
    }
    /// Finishes the active consumer wait and adds its elapsed duration.
    pub fn finish_consumer_wait(&self) {
        let started = self
            .consumer_wait_started
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(started) = started {
            self.record_wait(
                WaitCategory::Consumer,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
    }
    /// Adds time spent encoding a result batch for its client.
    pub fn record_encoding(&self, elapsed_ns: u64) {
        self.encoding_ns.add(elapsed_ns);
    }
    /// Adds time spent handing encoded result bytes to the client transport.
    pub fn record_transport(&self, elapsed_ns: u64) {
        self.transport_ns.add(elapsed_ns);
    }
    /// Records Arrow buffer footprint gathered at a client result boundary.
    pub fn record_output_materialized_buffer_bytes(&self, bytes: usize) {
        self.output_materialized_buffer_bytes
            .add(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Publishes buffer-owned gauges without logging result payloads.
    pub fn record_result_buffer_snapshot(&self, metrics: ResultBufferMetrics) {
        self.result_reserved_bytes
            .store(metrics.reserved_bytes, Ordering::Relaxed);
        self.result_retained_bytes
            .store(metrics.retained_bytes, Ordering::Relaxed);
        self.result_pending_batches
            .store(metrics.pending_batches, Ordering::Relaxed);
        self.result_queued_batches
            .store(metrics.queued_batches, Ordering::Relaxed);
        self.result_retained_arrays
            .store(metrics.retained_arrays, Ordering::Relaxed);
        self.peak_result_reserved_bytes
            .fetch_max(metrics.reserved_bytes, Ordering::Relaxed);
        self.peak_result_retained_bytes
            .fetch_max(metrics.retained_bytes, Ordering::Relaxed);
        self.peak_result_queued_batches
            .fetch_max(metrics.queued_batches, Ordering::Relaxed);
    }

    fn wait_counter(&self, category: WaitCategory) -> &OperatorCounter {
        match category {
            WaitCategory::Io => &self.io_wait_ns,
            WaitCategory::ResultCapacity => &self.capacity_wait_ns,
            WaitCategory::Consumer => &self.consumer_wait_ns,
            WaitCategory::External => &self.external_wait_ns,
            WaitCategory::Other => &self.other_wait_ns,
        }
    }
}
