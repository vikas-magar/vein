//! Query-owned memory budget and shared accounting state.

mod leases;
mod reserve;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::memory::{ExecutionResourceLimits, MemoryTrackerInner};
use crate::spill::SpillStorage;
use common::cancellation::CancellationToken;

/// Shared byte budget for blocking operators in one task execution.
///
/// Clones share their counters and configured limit. Reservations release their
/// bytes on drop, including success, error, and cancellation paths.
#[derive(Clone, Debug)]
pub struct QueryMemoryTracker {
    pub(super) inner: Arc<MemoryTrackerInner>,
}

impl QueryMemoryTracker {
    /// Create a tracker with a byte limit and the execution cancellation token.
    pub fn new(limit: usize, cancel: CancellationToken) -> Self {
        Self::with_resource_limits(ExecutionResourceLimits::new(limit, u64::MAX), cancel)
    }

    /// Create a tracker with query memory and spill-disk budgets.
    pub fn with_resource_limits(
        limits: ExecutionResourceLimits,
        cancel: CancellationToken,
    ) -> Self {
        Self::with_spill_storage(
            limits,
            cancel,
            Arc::new(crate::spill::LocalSpillStorage::new()),
        )
    }

    /// Create a tracker backed by a caller-provided query-local spill store.
    pub fn with_spill_storage(
        limits: ExecutionResourceLimits,
        cancel: CancellationToken,
        storage: Arc<dyn SpillStorage>,
    ) -> Self {
        Self {
            inner: Arc::new(MemoryTrackerInner {
                limit: limits.memory_bytes,
                used: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                cancel: cancel.clone(),
                spill: crate::spill::SpillManager::with_storage(
                    cancel,
                    limits.spill_disk_bytes,
                    storage,
                ),
                retained_arrays: std::sync::Mutex::new(std::collections::HashMap::new()),
                retained_array_requests: AtomicUsize::new(0),
            }),
        }
    }

    /// Create a tracker using the platform's maximum addressable size.
    pub fn unlimited(cancel: CancellationToken) -> Self {
        Self::new(usize::MAX, cancel)
    }

    /// Configured limit in bytes.
    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    /// Whether a bounded-memory spill path can never be required.
    pub fn is_unlimited(&self) -> bool {
        self.inner.limit == usize::MAX
    }

    /// Bytes currently reserved by live operator state.
    pub fn used(&self) -> usize {
        self.inner.used.load(Ordering::Acquire)
    }

    /// Highest observed reservation total.
    pub fn peak(&self) -> usize {
        self.inner.peak.load(Ordering::Acquire)
    }

    /// Stop blocking-operator work promptly when the owning query is cancelled.
    pub fn check_cancelled(&self) -> common::Result<()> {
        if self.inner.cancel.is_cancelled() {
            Err(error::VeinError::cancelled())
        } else {
            Ok(())
        }
    }
}
