use std::io::Write;

use common::cancellation::CancellationToken;
use error::VeinError;

use crate::memory::{ExecutionResourceLimits, QueryMemoryTracker};

#[test]
fn query_spill_runs_are_unique_accounted_and_cleaned_with_tracker() {
    let tracker = QueryMemoryTracker::unlimited(CancellationToken::new());
    let manager = tracker.spill_manager();
    let mut first_pending = manager.create_run().expect("create first run");
    let mut second_pending = manager.create_run().expect("create second run");
    let directory = manager.local_directory().expect("local spill directory initialized");
    let mut writer = first_pending.writer().expect("first writer");
    writer.write_all(b"run").expect("write run marker");
    let first = first_pending.commit(writer).expect("commit first run");
    let second_writer = second_pending.writer().expect("second writer");
    let second = second_pending.commit(second_writer).expect("commit empty run");
    assert_eq!(tracker.spill_bytes_used(), 3);
    assert_eq!(tracker.spill_bytes_peak(), 3);
    assert!(manager.exists(&first));
    drop(first);
    drop(second);
    assert_eq!(tracker.spill_bytes_used(), 0);
    drop(tracker);
    drop(manager);
    assert!(!directory.exists());
}

#[test]
fn canceled_query_cannot_create_spill_directory_or_file() {
    let cancel = CancellationToken::new();
    let tracker = QueryMemoryTracker::unlimited(cancel.clone());
    cancel.cancel();
    assert!(matches!(tracker.spill_manager().create_run(), Err(VeinError::Cancelled)));
    assert!(tracker.spill_manager().local_directory().is_none());
}

#[test]
fn configured_spill_limit_cleans_partial_runs() {
    let tracker = QueryMemoryTracker::with_resource_limits(
        ExecutionResourceLimits::new(64, 4), CancellationToken::new());
    let manager = tracker.spill_manager();
    let mut pending = manager.create_run().expect("create bounded spill run");
    let directory = manager.local_directory().expect("spill directory created");
    let mut writer = pending.writer().expect("create writer");
    assert!(writer.write_all(b"12345").is_err());
    assert!(matches!(pending.commit(writer), Err(VeinError::ResourceExhausted { limit: 4, .. })));
    assert_eq!(tracker.spill_bytes_used(), 0);
    drop(tracker);
    drop(manager);
    assert!(!directory.exists());
}
