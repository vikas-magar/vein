use std::num::NonZeroUsize;

use common::cancellation::CancellationToken;

use super::support::{schema, source_run};
use crate::memory::QueryMemoryTracker;
use crate::operators::join::spill::{JoinPartitionCursor, JoinSpillExecutionConfig};

#[test]
fn cancellation_after_a_yield_keeps_sources_and_cleans_pending_children() {
    let cancel = CancellationToken::new();
    let tracker = QueryMemoryTracker::unlimited(cancel.clone());
    let schema = schema();
    let source = source_run(&tracker, &schema, &[3, 4, 5, 6]).expect("write source");
    let manager = tracker.spill_manager();
    let cursor_config =
        JoinSpillExecutionConfig::new(NonZeroUsize::new(1).expect("nonzero test quantum"));
    let mut cursor = JoinPartitionCursor::new(
        std::slice::from_ref(&source),
        schema,
        tracker.clone(),
        0,
        cursor_config,
    )
        .expect("create cursor");

    cursor.step().expect("open source reader");
    cursor.step().expect("read source batch");
    cursor.step().expect("route first bounded slice");
    assert_eq!(cursor.rows_processed_last_step(), 1);
    assert!(tracker.used() > 0);
    cancel.cancel();
    assert!(cursor.step().is_err(), "cancellation is terminal");
    assert!(cursor.step().is_err(), "failed cursor rejects retries");
    drop(cursor);

    assert!(
        manager.exists(&source.run),
        "source remains available to caller"
    );
    assert_eq!(
        tracker.used(),
        0,
        "decoded arrays and row indexes are released"
    );
    assert_eq!(
        tracker.spill_bytes_used(),
        source.bytes,
        "pending children were removed"
    );
}
