use std::sync::Arc;

use common::cancellation::CancellationToken;

use crate::memory::QueryMemoryTracker;

#[test]
fn retained_array_leases_are_shared_and_released_after_the_last_view() {
    let tracker = QueryMemoryTracker::new(32, CancellationToken::new());
    let first = tracker.lease_retained_array(7, 16, "retained test array").unwrap();
    let second = tracker.lease_retained_array(7, 16, "retained test array").unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(tracker.used(), 16);
    drop(first);
    assert_eq!(tracker.used(), 16);
    drop(second);
    assert_eq!(tracker.used(), 0);

    let replacement = tracker.lease_retained_array(7, 8, "replacement test array").unwrap();
    assert_eq!(tracker.used(), 8);
    drop(replacement);
    assert_eq!(tracker.used(), 0);
}
