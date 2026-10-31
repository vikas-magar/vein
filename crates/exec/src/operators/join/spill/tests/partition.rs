use std::num::NonZeroUsize;

use super::support::{expected_hashes, hashes, limited_tracker, schema, source_run, tracker};
use crate::operators::join::spill::{JoinPartitionCursor, JoinSpillExecutionConfig};

#[test]
fn cursor_yields_within_quantum_and_routes_every_saved_hash_once() {
    let tracker = limited_tracker(2048, 1024 * 1024);
    let schema = schema();
    let input = [1, 2, 3, 4, 5, 6, 7, 8];
    let source = source_run(&tracker, &schema, &input).expect("write source");
    let manager = tracker.spill_manager();
    let quantum = NonZeroUsize::new(2).expect("nonzero test quantum");
    let mut cursor = JoinPartitionCursor::new(
        std::slice::from_ref(&source),
        schema.clone(),
        tracker.clone(),
        0,
        JoinSpillExecutionConfig::new(quantum),
    )
        .expect("create cursor");
    assert!(tracker.used() > 0, "row-index workspace is accounted");

    let children = loop {
        let result = cursor.step().expect("advance partition cursor");
        assert!(cursor.rows_processed_last_step() <= quantum.get());
        assert!(tracker.used() <= tracker.limit(), "reservations obey the query cap");
        assert!(
            manager.exists(&source.run),
            "parent stays live through commit"
        );
        if let Some(children) = result {
            break children;
        }
    };

    let mut observed = Vec::new();
    for (side, child) in children.iter().enumerate() {
        if let Some(child) = child {
            let child_hashes = hashes(child, &schema);
            assert!(child_hashes.iter().all(|hash| hash & 1 == side as u64));
            observed.extend(child_hashes);
        }
    }
    observed.sort_unstable();
    let mut expected = expected_hashes(&input);
    expected.sort_unstable();
    assert_eq!(observed, expected, "partition writes each input row once");
    assert_eq!(
        tracker.used(),
        0,
        "batch leases and workspace release at completion"
    );
}

#[test]
fn partition_drops_empty_child_run() {
    let tracker = tracker();
    let schema = schema();
    let source = source_run(&tracker, &schema, &[1, 3, 5]).expect("write source");
    let all_hashes = hashes(&source, &schema);
    let unused_bit = (0..u64::BITS)
        .find(|bit| all_hashes.iter().all(|hash| hash & (1_u64 << bit) == 0))
        .expect("find unused routing bit");

    let mut cursor = JoinPartitionCursor::new(
        std::slice::from_ref(&source),
        schema.clone(),
        tracker.clone(),
        unused_bit,
        JoinSpillExecutionConfig::default(),
    )
    .expect("create partition cursor");
    let children = loop {
        if let Some(children) = cursor.step().expect("partition into one nonempty child") {
            break children;
        }
    };

    assert!(children[0].is_some());
    assert!(children[1].is_none());
}
