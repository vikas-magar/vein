//! Query-scoped resource accounting for blocking operators.
//!
//! Reservations are acquired before owned state grows and released through RAII.
//! Retained Arrow arrays share one lease by identity; spill-decoded arrays keep
//! that lease while zero-copy output views reference them.

mod limits;
mod reservation;
#[cfg(test)]
mod tests;
mod tracker;

pub(crate) mod batch;
pub use limits::ExecutionResourceLimits;
pub use reservation::MemoryReservation;
pub use tracker::QueryMemoryTracker;

use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Mutex, Weak};

use crate::spill::SpillManager;
use common::cancellation::CancellationToken;

#[derive(Debug)]
struct MemoryTrackerInner {
    limit: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    cancel: CancellationToken,
    spill: SpillManager,
    retained_arrays: Mutex<HashMap<usize, Weak<MemoryReservation>>>,
    retained_array_requests: AtomicUsize,
}
