use super::QueryExecutionTelemetry;
use common::identifiers::QueryId;
use std::sync::atomic::Ordering;

/// Point-in-time counters and buffer gauges; no result payloads are retained.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QueryTelemetrySnapshot {
    /// Number of bounded scheduler turns.
    pub turns: u64,
    /// Turns that exhausted their work budget and yielded.
    pub yields: u64,
    /// Total waits observed across scheduler and consumer boundaries.
    pub waits: u64,
    /// Waits classified as source or resource I/O.
    pub io_blocks: u64,
    /// Waits for output-buffer capacity.
    pub result_capacity_blocks: u64,
    /// Waits initiated by a result consumer.
    pub consumer_blocks: u64,
    /// Waits for external resources.
    pub external_blocks: u64,
    /// Waits without a more specific category.
    pub other_blocks: u64,
    /// Resource wake notifications received by the scheduler.
    pub wakes: u64,
    /// Synchronous scheduler and operator work, excluding parked time.
    pub synchronous_compute_ns: u64,
    /// Time parked on I/O readiness.
    pub io_wait_ns: u64,
    /// Time parked awaiting result-buffer capacity.
    pub result_capacity_wait_ns: u64,
    /// Time a query cursor was pending for consumer-visible output.
    pub consumer_wait_ns: u64,
    /// Time parked on external resources.
    pub external_wait_ns: u64,
    /// Time parked for an uncategorized resource.
    pub other_wait_ns: u64,
    /// Time spent encoding result views into client packets.
    pub encoding_ns: u64,
    /// Time spent transferring encoded packets to a client.
    pub transport_ns: u64,
    /// Arrow buffer footprint gathered while compacting or encoding client results.
    pub output_materialized_buffer_bytes: u64,
    /// Producer capacity currently reserved but not yet prepared.
    pub result_buffer_reserved_bytes: usize,
    /// Unique Arrow array and view metadata footprint owned by the buffer.
    pub result_buffer_retained_bytes: usize,
    /// Prepared output views still held by producers.
    pub result_buffer_pending_batches: usize,
    /// Published output views awaiting fetch.
    pub result_buffer_queued_batches: usize,
    /// Distinct Arrow arrays retained by pending or queued output.
    pub result_buffer_retained_arrays: usize,
    /// High-water mark of producer capacity reserved.
    pub result_buffer_peak_reserved_bytes: usize,
    /// High-water mark of buffer-owned result memory.
    pub result_buffer_peak_retained_bytes: usize,
    /// High-water mark of output batches awaiting fetch.
    pub result_buffer_peak_queued_batches: usize,
}

impl QueryExecutionTelemetry {
    /// Returns an atomic-counter snapshot without reading result payloads.
    pub fn snapshot(&self) -> QueryTelemetrySnapshot {
        QueryTelemetrySnapshot {
            turns: self.turns.value(),
            yields: self.yields.value(),
            waits: self.waits.value(),
            io_blocks: self.blocks[0].value(),
            result_capacity_blocks: self.blocks[1].value(),
            consumer_blocks: self.blocks[2].value(),
            external_blocks: self.blocks[3].value(),
            other_blocks: self.blocks[4].value(),
            wakes: self.wakes.value(),
            synchronous_compute_ns: self.compute_ns.value(),
            io_wait_ns: self.io_wait_ns.value(),
            result_capacity_wait_ns: self.capacity_wait_ns.value(),
            consumer_wait_ns: self.consumer_wait_ns.value(),
            external_wait_ns: self.external_wait_ns.value(),
            other_wait_ns: self.other_wait_ns.value(),
            encoding_ns: self.encoding_ns.value(),
            transport_ns: self.transport_ns.value(),
            output_materialized_buffer_bytes: self.output_materialized_buffer_bytes.value(),
            result_buffer_reserved_bytes: self.result_reserved_bytes.load(Ordering::Relaxed),
            result_buffer_retained_bytes: self.result_retained_bytes.load(Ordering::Relaxed),
            result_buffer_pending_batches: self.result_pending_batches.load(Ordering::Relaxed),
            result_buffer_queued_batches: self.result_queued_batches.load(Ordering::Relaxed),
            result_buffer_retained_arrays: self.result_retained_arrays.load(Ordering::Relaxed),
            result_buffer_peak_reserved_bytes: self.peak_result_reserved_bytes.load(Ordering::Relaxed),
            result_buffer_peak_retained_bytes: self.peak_result_retained_bytes.load(Ordering::Relaxed),
            result_buffer_peak_queued_batches: self.peak_result_queued_batches.load(Ordering::Relaxed),
        }
    }

    /// Emits one bounded final event; repeated terminal notifications are ignored.
    pub fn report_terminal(
        &self,
        query: QueryId,
        status: &'static str,
        memory_peak: usize,
        spill_bytes: u64,
    ) {
        if self.terminal_reported.set(()).is_err() {
            return;
        }
        let metrics = self.snapshot();
        tracing::info!(target: "vein.audit", event = "query_execution_metrics",
            query_id = %query, status, turns = metrics.turns, yields = metrics.yields,
            waits = metrics.waits, io_blocks = metrics.io_blocks,
            result_capacity_blocks = metrics.result_capacity_blocks, consumer_blocks = metrics.consumer_blocks,
            external_blocks = metrics.external_blocks, other_blocks = metrics.other_blocks, wakes = metrics.wakes,
            synchronous_compute_ns = metrics.synchronous_compute_ns,
            io_wait_ns = metrics.io_wait_ns, result_capacity_wait_ns = metrics.result_capacity_wait_ns,
            consumer_wait_ns = metrics.consumer_wait_ns, external_wait_ns = metrics.external_wait_ns,
            other_wait_ns = metrics.other_wait_ns, encoding_ns = metrics.encoding_ns,
            transport_ns = metrics.transport_ns,
            output_materialized_buffer_bytes = metrics.output_materialized_buffer_bytes,
            memory_peak_bytes = memory_peak, spill_bytes,
            result_buffer_reserved_bytes = metrics.result_buffer_reserved_bytes,
            result_buffer_retained_bytes = metrics.result_buffer_retained_bytes,
            result_buffer_pending_batches = metrics.result_buffer_pending_batches,
            result_buffer_queued_batches = metrics.result_buffer_queued_batches,
            result_buffer_retained_arrays = metrics.result_buffer_retained_arrays,
            result_buffer_peak_reserved_bytes = metrics.result_buffer_peak_reserved_bytes,
            result_buffer_peak_retained_bytes = metrics.result_buffer_peak_retained_bytes,
            result_buffer_peak_queued_batches = metrics.result_buffer_peak_queued_batches,
            timing_scopes = "independent_and_may_overlap",
            "bounded query execution metrics");
    }
}
