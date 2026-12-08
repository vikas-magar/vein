use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::Result;
use error::VeinError;

use crate::memory::{MemoryReservation, QueryMemoryTracker};
use crate::spill::SpillManager;

impl QueryMemoryTracker {
    /// Share one reservation for an Arrow array retained by blocking operators.
    ///
    /// The weak registry deduplicates the same array across composed views
    /// without extending its lifetime. Stale entries are pruned amortized.
    pub(crate) fn lease_retained_array(
        &self,
        identity: usize,
        bytes: usize,
        resource: &'static str,
    ) -> Result<Arc<MemoryReservation>> {
        let mut retained = self
            .inner
            .retained_arrays
            .lock()
            .map_err(|_| VeinError::internal("retained array lease registry poisoned"))?;
        if let Some(lease) = retained.get(&identity).and_then(std::sync::Weak::upgrade) {
            return Ok(lease);
        }

        let lease = Arc::new(self.reserve(bytes, resource)?);
        retained.insert(identity, Arc::downgrade(&lease));
        let request = self
            .inner
            .retained_array_requests
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        if request.is_multiple_of(256) {
            retained.retain(|_, lease| lease.strong_count() != 0);
        }
        Ok(lease)
    }

    pub(crate) fn identity(&self) -> usize {
        Arc::as_ptr(&self.inner) as usize
    }

    /// Shared temporary-run lifecycle for all blocking operators in this query.
    pub(crate) fn spill_manager(&self) -> SpillManager {
        self.inner.spill.clone()
    }

    /// Current temporary storage charged to this query.
    pub fn spill_bytes_used(&self) -> u64 {
        self.inner.spill.disk_used()
    }

    /// Peak temporary storage charged to this query.
    pub fn spill_bytes_peak(&self) -> u64 {
        self.inner.spill.disk_peak()
    }

    /// Configured query spill-disk limit in bytes.
    pub fn spill_bytes_limit(&self) -> u64 {
        self.inner.spill.disk_limit()
    }
}
