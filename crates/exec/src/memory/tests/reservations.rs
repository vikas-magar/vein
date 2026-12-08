use common::cancellation::CancellationToken;
use error::VeinError;

use crate::memory::QueryMemoryTracker;

#[test]
fn reservation_honors_exact_limit_and_releases_on_drop() {
    let tracker = QueryMemoryTracker::new(16, CancellationToken::new());
    let reservation = tracker.reserve(16, "test state").expect("exact budget fits");
    assert_eq!(tracker.used(), 16);
    assert_eq!(tracker.peak(), 16);
    assert!(matches!(tracker.reserve(1, "test state"), Err(VeinError::ResourceExhausted { requested: 1, limit: 16, .. })));
    drop(reservation);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn reservation_growth_and_shrink_update_shared_accounting() {
    let tracker = QueryMemoryTracker::new(32, CancellationToken::new());
    let mut reservation = tracker.reserve(8, "test state").expect("initial reserve");
    reservation.grow(12, "test state").expect("grow reservation");
    assert_eq!(reservation.bytes(), 20);
    assert_eq!(tracker.used(), 20);
    reservation.shrink(5);
    assert_eq!(reservation.bytes(), 15);
    assert_eq!(tracker.used(), 15);
    drop(reservation);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn absorb_transfers_usage_between_independent_trackers() {
    let source = QueryMemoryTracker::new(32, CancellationToken::new());
    let destination = QueryMemoryTracker::new(32, CancellationToken::new());
    let mut retained = destination.reserve(8, "destination state").unwrap();
    let incoming = source.reserve(12, "source state").unwrap();
    retained.absorb(incoming).expect("transfer incoming reservation");
    assert_eq!(source.used(), 0);
    assert_eq!(destination.used(), 20);
    assert_eq!(retained.bytes(), 20);
    drop(retained);
    assert_eq!(destination.used(), 0);
}

#[test]
fn failed_absorb_releases_incoming_state_without_changing_destination() {
    let source = QueryMemoryTracker::new(32, CancellationToken::new());
    let destination = QueryMemoryTracker::new(16, CancellationToken::new());
    let mut retained = destination.reserve(8, "destination state").unwrap();
    let incoming = source.reserve(12, "source state").unwrap();
    assert!(matches!(retained.absorb(incoming), Err(VeinError::ResourceExhausted { .. })));
    assert_eq!(source.used(), 0);
    assert_eq!(destination.used(), 8);
    assert_eq!(retained.bytes(), 8);
}

#[test]
fn canceled_execution_cannot_reserve_more_memory() {
    let cancel = CancellationToken::new();
    let tracker = QueryMemoryTracker::new(128, cancel.clone());
    let reservation = tracker.reserve(64, "test state").expect("initial reserve");
    cancel.cancel();
    assert!(matches!(tracker.reserve(1, "test state"), Err(VeinError::Cancelled)));
    drop(reservation);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn concurrent_reservations_never_cross_the_limit() {
    let tracker = QueryMemoryTracker::new(64, CancellationToken::new());
    let threads = (0..8).map(|_| {
        let tracker = tracker.clone();
        std::thread::spawn(move || tracker.reserve(16, "parallel state").ok())
    }).collect::<Vec<_>>();
    let reservations = threads.into_iter().filter_map(|thread| thread.join().unwrap()).collect::<Vec<_>>();
    assert_eq!(reservations.len(), 4);
    assert_eq!(tracker.used(), 64);
    drop(reservations);
    assert_eq!(tracker.used(), 0);
    assert!(tracker.peak() <= tracker.limit());
}
