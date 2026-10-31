use super::*;
use std::num::NonZeroUsize;

#[test]
fn partition_cursor_processes_a_bounded_group_quantum_and_releases_leases() {
    let layout = AggregateSpillSchema::try_new(vec![VeinDataType::Int64], vec![vec![0]])
        .expect("create spill schema");
    let tracker = QueryMemoryTracker::new(8 * 1024, common::cancellation::CancellationToken::new());
    let key: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8));
    let source = managed_run(
        &layout,
        &tracker,
        (0..8).map(|row| sample_group(
            0, Some((Arc::clone(&key), row)), i64::try_from(row).expect("hash fits i64"),
        )),
    );
    let mut cursor = AggregatePartitionCursor::with_config(
        &layout,
        vec![source.clone()],
        tracker.clone(),
        0,
        AggregateSpillExecutionConfig::new(NonZeroUsize::new(1).expect("nonzero quantum")),
    )
        .expect("create bounded partition cursor");

    let mut processed = 0;
    let children = loop {
        let output = cursor.step().expect("advance partition");
        let step_groups = cursor.last_step_group_count();
        assert!(step_groups <= 1, "one step must stay within its configured quantum");
        processed += step_groups;
        if let Some(children) = output {
            break children;
        }
    };

    assert_eq!(processed, 8, "every input group is partitioned exactly once");
    assert_eq!(tracker.used(), 0, "decoded key leases release after partitioning");
    assert!(children.iter().any(Option::is_some));
    drop(children);
    drop(cursor);
    drop(source);
    assert_eq!(tracker.spill_bytes_used(), 0, "completed runs are released");
}

#[test]
fn cancel_after_partition_suspension_keeps_only_owned_input_and_releases_output() {
    let layout = AggregateSpillSchema::try_new(vec![VeinDataType::Int64], vec![vec![0]])
        .expect("create spill schema");
    let cancellation = common::cancellation::CancellationToken::new();
    let tracker = QueryMemoryTracker::new(8 * 1024, cancellation.clone());
    let key: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4));
    let source = managed_run(
        &layout,
        &tracker,
        (0..4).map(|row| sample_group(
            0, Some((Arc::clone(&key), row)), i64::try_from(row).expect("hash fits i64"),
        )),
    );
    let manager = tracker.spill_manager();
    let directory = manager.local_directory().expect("spill directory");
    let baseline = tracker.used();
    let mut cursor = AggregatePartitionCursor::with_config(
        &layout,
        vec![source.clone()],
        tracker.clone(),
        0,
        AggregateSpillExecutionConfig::new(NonZeroUsize::new(1).expect("nonzero quantum")),
    )
        .expect("create bounded partition cursor");

    while cursor.last_step_group_count() == 0 {
        cursor.step().expect("read until the first bounded group step");
    }
    cancellation.cancel();
    assert!(matches!(cursor.step(), Err(VeinError::Cancelled)));
    assert!(manager.exists(&source), "input run remains owned by the caller");
    drop(cursor);
    assert_eq!(tracker.used(), baseline, "pending decoded reservations are released");
    drop(source);
    drop(tracker);
    drop(manager);
    assert!(!directory.exists(), "cancellation removes temporary child runs");
}
