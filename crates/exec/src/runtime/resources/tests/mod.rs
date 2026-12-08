use super::telemetry::QueryExecutionTelemetry;
use crate::pipeline::resumable::WaitCategory;
use crate::pipeline::resumable::result::ResultBufferMetrics;
use common::identifiers::QueryId;
use common::statistics::QueryStatisticsContext;

#[test]
fn telemetry_counters_share_the_query_statistics_authority() {
    let statistics = QueryStatisticsContext::new([]);
    let telemetry = QueryExecutionTelemetry::new(&statistics, QueryId::new());

    telemetry.record_turn(17, true);
    telemetry.record_block(WaitCategory::Io);
    telemetry.record_wait_duration(WaitCategory::Io, 31);
    telemetry.record_wake();
    telemetry.record_wait(WaitCategory::Consumer, 7);

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.turns, 1);
    assert_eq!(snapshot.yields, 1);
    assert_eq!(snapshot.waits, 2);
    assert_eq!(snapshot.io_blocks, 1);
    assert_eq!(snapshot.consumer_blocks, 1);
    assert_eq!(snapshot.wakes, 1);
    assert_eq!(snapshot.synchronous_compute_ns, 17);
    assert_eq!(snapshot.io_wait_ns, 31);
    assert_eq!(snapshot.consumer_wait_ns, 7);

    let operators = statistics.operator_statistics();
    assert_eq!(operators.len(), 1);
    assert_eq!(operators[0].operator, "query_execution");
    assert_eq!(operators[0].metrics["resumable_turns"], 1);
    assert_eq!(operators[0].metrics["wait_blocks_io"], 1);
    assert_eq!(operators[0].metrics["result_transport_ns"], 0);
}

#[test]
fn wait_categories_have_stable_bounded_labels_and_slots() {
    let categories = [
        WaitCategory::Io,
        WaitCategory::ResultCapacity,
        WaitCategory::Consumer,
        WaitCategory::External,
        WaitCategory::Other,
    ];
    let labels = ["io", "result_capacity", "consumer", "external", "other"];

    for (index, (category, label)) in categories.into_iter().zip(labels).enumerate() {
        assert_eq!(category.index(), index);
        assert_eq!(category.label(), label);
    }
}

#[test]
fn result_buffer_gauges_keep_current_and_high_water_values() {
    let statistics = QueryStatisticsContext::new([]);
    let telemetry = QueryExecutionTelemetry::new(&statistics, QueryId::new());
    telemetry.record_result_buffer_snapshot(ResultBufferMetrics {
        reserved_bytes: 128,
        retained_bytes: 256,
        pending_batches: 2,
        queued_batches: 3,
        retained_arrays: 4,
    });
    telemetry.record_result_buffer_snapshot(ResultBufferMetrics {
        reserved_bytes: 64,
        retained_bytes: 32,
        pending_batches: 1,
        queued_batches: 1,
        retained_arrays: 2,
    });

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.result_buffer_reserved_bytes, 64);
    assert_eq!(snapshot.result_buffer_retained_bytes, 32);
    assert_eq!(snapshot.result_buffer_pending_batches, 1);
    assert_eq!(snapshot.result_buffer_queued_batches, 1);
    assert_eq!(snapshot.result_buffer_retained_arrays, 2);
    assert_eq!(snapshot.result_buffer_peak_reserved_bytes, 128);
    assert_eq!(snapshot.result_buffer_peak_retained_bytes, 256);
    assert_eq!(snapshot.result_buffer_peak_queued_batches, 3);
}
