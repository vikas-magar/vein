use std::sync::atomic::Ordering;

use common::Result;
use error::VeinError;

use crate::memory::{MemoryReservation, QueryMemoryTracker};

impl QueryMemoryTracker {
    /// Reserve bytes before growing an operator-owned allocation.
    pub fn reserve(&self, bytes: usize, resource: &'static str) -> Result<MemoryReservation> {
        if self.inner.cancel.is_cancelled() {
            return Err(VeinError::cancelled());
        }

        let mut used = self.inner.used.load(Ordering::Acquire);
        loop {
            let Some(next) = used.checked_add(bytes) else {
                return Err(limit_error(resource, bytes, self.inner.limit, used));
            };
            if next > self.inner.limit {
                return Err(limit_error(resource, bytes, self.inner.limit, used));
            }
            match self.inner.used.compare_exchange_weak(
                used, next, Ordering::AcqRel, Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.inner.peak.fetch_max(next, Ordering::AcqRel);
                    if tracing::enabled!(target: "vein.audit", tracing::Level::DEBUG) {
                        tracing::debug!(target: "vein.audit", event = "memory_reservation_acquired",
                            resource, reserved_bytes = bytes, memory_used_bytes = next,
                            memory_peak_bytes = self.inner.peak.load(Ordering::Relaxed),
                            memory_limit_bytes = self.inner.limit, "memory_reservation_acquired");
                    }
                    return Ok(MemoryReservation::new(self.clone(), bytes));
                }
                Err(actual) => used = actual,
            }
        }
    }
}

fn limit_error(resource: &'static str, requested: usize, limit: usize, used: usize) -> VeinError {
    tracing::warn!(target: "vein.audit", event = "query_memory_limit_exceeded",
        resource, used_bytes = used, requested_bytes = requested, limit_bytes = limit,
        "query memory limit exceeded");
    VeinError::resource_exhausted(resource, requested as u128, limit as u128)
}
