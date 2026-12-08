//! Shared query-level spill ownership, cancellation, and disk accounting.

mod run;
#[cfg(test)]
mod tests;
mod writer;

pub(crate) use run::{PendingSpillRun, SpillRun};
pub(crate) use writer::SpillWriteHandle;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use common::Result;
use common::cancellation::CancellationToken;
use error::VeinError;

use super::storage::{SpillRunId, SpillStorage};

struct SpillManagerInner {
    storage: Arc<dyn SpillStorage>,
    cancellation: CancellationToken,
    disk_limit: u64,
    disk_used: AtomicU64,
    disk_peak: AtomicU64,
}

struct SpillRunInner {
    manager: Arc<SpillManagerInner>,
    id: SpillRunId,
    bytes: AtomicU64,
    deleted: AtomicBool,
}

/// Shared query-level owner for temporary runs and their disk budget.
#[derive(Clone)]
pub(crate) struct SpillManager {
    inner: Arc<SpillManagerInner>,
}

impl std::fmt::Debug for SpillManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillManager")
            .field("disk_limit", &self.inner.disk_limit)
            .field("disk_used", &self.disk_used())
            .field("disk_peak", &self.disk_peak())
            .finish_non_exhaustive()
    }
}

impl SpillManager {
    pub(crate) fn with_storage(
        cancellation: CancellationToken,
        disk_limit: u64,
        storage: Arc<dyn SpillStorage>,
    ) -> Self {
        Self {
            inner: Arc::new(SpillManagerInner {
                storage,
                cancellation,
                disk_limit,
                disk_used: AtomicU64::new(0),
                disk_peak: AtomicU64::new(0),
            }),
        }
    }

    pub(crate) fn create_run(&self) -> Result<PendingSpillRun> {
        self.check_cancelled()?;
        let (id, stream) = self.inner.storage.create()?;
        let state = Arc::new(SpillRunInner {
            manager: Arc::clone(&self.inner),
            id,
            bytes: AtomicU64::new(0),
            deleted: AtomicBool::new(false),
        });
        Ok(PendingSpillRun {
            state,
            stream: Some(stream),
        })
    }

    pub(crate) fn check_cancelled(&self) -> Result<()> {
        if self.inner.cancellation.is_cancelled() {
            Err(VeinError::cancelled())
        } else {
            Ok(())
        }
    }

    pub(crate) fn disk_used(&self) -> u64 {
        self.inner.disk_used.load(Ordering::Acquire)
    }

    pub(crate) fn disk_peak(&self) -> u64 {
        self.inner.disk_peak.load(Ordering::Acquire)
    }

    pub(crate) fn disk_limit(&self) -> u64 {
        self.inner.disk_limit
    }

    #[cfg(test)]
    pub(crate) fn exists(&self, run: &SpillRun) -> bool {
        self.inner.storage.exists(&run.state.id)
    }

    #[cfg(test)]
    pub(crate) fn local_directory(&self) -> Option<std::path::PathBuf> {
        self.inner.storage.root_path()
    }
}

impl SpillManagerInner {
    fn reserve_disk(&self, bytes: u64) -> bool {
        let mut used = self.disk_used.load(Ordering::Acquire);
        loop {
            let Some(next) = used.checked_add(bytes) else {
                return false;
            };
            if next > self.disk_limit {
                return false;
            }
            match self.disk_used.compare_exchange_weak(
                used,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.disk_peak.fetch_max(next, Ordering::AcqRel);
                    return true;
                }
                Err(actual) => used = actual,
            }
        }
    }

    fn release_disk(&self, bytes: u64) {
        if bytes > 0 {
            self.disk_used.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}
