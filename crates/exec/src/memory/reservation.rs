use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::Result;
use error::VeinError;

use super::QueryMemoryTracker;

/// RAII ownership of a portion of a query memory budget.
#[derive(Debug)]
pub struct MemoryReservation {
    tracker: QueryMemoryTracker,
    bytes: usize,
}

impl crate::pipeline::view::ViewMemoryLease for MemoryReservation {
    fn tracker_id(&self) -> usize {
        self.tracker.identity()
    }
}

impl MemoryReservation {
    pub(super) fn new(tracker: QueryMemoryTracker, bytes: usize) -> Self {
        Self { tracker, bytes }
    }

    /// Bytes held by this reservation.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Grow the reservation before growing its backing allocation.
    pub fn grow(&mut self, bytes: usize, resource: &'static str) -> Result<()> {
        let mut extra = self.tracker.reserve(bytes, resource)?;
        self.bytes = self.bytes.checked_add(extra.bytes)
            .ok_or_else(|| VeinError::internal("memory reservation size overflow after successful reserve"))?;
        extra.bytes = 0;
        Ok(())
    }

    /// Release bytes after the corresponding allocation has been removed.
    pub fn shrink(&mut self, bytes: usize) {
        let released = bytes.min(self.bytes);
        self.bytes -= released;
        let used = self.tracker.inner.used.fetch_sub(released, Ordering::AcqRel) - released;
        trace_release(&self.tracker, released, used);
    }

    /// Transfer another reservation into this owner.
    ///
    /// Cross-query transfers reserve the destination budget first. Dropping
    /// `other` then releases its original query's bytes.
    pub fn absorb(&mut self, mut other: Self) -> Result<()> {
        if !Arc::ptr_eq(&self.tracker.inner, &other.tracker.inner) {
            self.grow(other.bytes, "merged operator state")?;
            return Ok(());
        }
        self.bytes = self.bytes.checked_add(other.bytes)
            .ok_or_else(|| VeinError::internal("combined memory reservation overflow"))?;
        other.bytes = 0;
        Ok(())
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        let released = self.bytes;
        let used = self.tracker.inner.used.fetch_sub(released, Ordering::AcqRel)
            .saturating_sub(released);
        trace_release(&self.tracker, released, used);
    }
}

fn trace_release(tracker: &QueryMemoryTracker, released: usize, used: usize) {
    if tracing::enabled!(target: "vein.audit", tracing::Level::DEBUG) {
        tracing::debug!(target: "vein.audit", event = "memory_reservation_released",
            released_bytes = released, memory_used_bytes = used, memory_peak_bytes = tracker.peak(),
            memory_limit_bytes = tracker.limit(), "memory_reservation_released");
    }
}
