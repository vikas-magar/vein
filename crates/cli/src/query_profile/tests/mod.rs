use super::format::aggregate;
use common::statistics::{OperatorStatisticsIdentity, OperatorStatisticsSnapshot};
use std::collections::HashMap;

#[test]
fn profile_aggregates_worker_counters_by_canonical_operator() {
    let samples = [sample(4, 10, 12, 2, 1_500_000), sample(4, 11, 8, 1, 2_500_000)];
    let totals = aggregate(&samples);
    let total = &totals[&4];

    assert_eq!(total.workers.len(), 2);
    assert_eq!(total.stage_input_rows, 20);
    assert_eq!(total.stage_input_batches, 3);
    assert_eq!(total.stage_output_rows, 20);
    assert_eq!(total.stage_output_batches, 3);
    assert_eq!(total.elapsed_ns, 4_000_000);
    assert_eq!(total.blocks, 2);
}

#[test]
fn profile_header_reports_output_materialization_buffer_footprint() {
    let output = super::format::render(None, &[], 123);
    assert!(output.starts_with(
        "VEIN_PROFILE stage row counts sum across phases/workers; worker_ms is summed inclusive operator-step time and may overlap; output_materialized_buffer_bytes=123\n"
    ));
}

fn sample(node_id: u32, task_id: u128, rows: u64, batches: u64, elapsed_ns: u64) -> OperatorStatisticsSnapshot {
    OperatorStatisticsSnapshot {
        identity: OperatorStatisticsIdentity { node_id, task_id },
        operator: "resumable_operator",
        output_rows: rows,
        output_batches: batches,
        source_bytes_read: 0,
        elapsed_ns,
        metrics: HashMap::from([
            ("resumable_input_rows", rows),
            ("resumable_input_batches", batches),
            ("resumable_blocks", 1),
        ]),
    }
}
