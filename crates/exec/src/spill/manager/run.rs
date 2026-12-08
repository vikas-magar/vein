use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::Result;
use error::VeinError;

use crate::spill::SpillStream;

use super::SpillRunInner;
use super::writer::SpillWriteHandle;

/// An uncommitted run. Dropping it removes partial storage through shared state.
pub(crate) struct PendingSpillRun {
    pub(super) state: Arc<SpillRunInner>,
    pub(super) stream: Option<Box<dyn SpillStream>>,
}

impl PendingSpillRun {
    pub(crate) fn writer(&mut self) -> Result<SpillWriteHandle> {
        let stream = self
            .stream
            .take()
            .ok_or_else(|| VeinError::internal("spill run writer was already taken"))?;
        Ok(SpillWriteHandle {
            state: Arc::clone(&self.state),
            stream,
            failure: Arc::new(std::sync::Mutex::new(None)),
        })
    }

    pub(crate) fn commit(self, writer: SpillWriteHandle) -> Result<SpillRun> {
        if !Arc::ptr_eq(&self.state, &writer.state) {
            return Err(VeinError::internal(
                "spill writer belongs to a different run",
            ));
        }
        if let Some((requested, limit)) = writer
            .failure
            .lock()
            .map_err(|_| VeinError::internal("spill error state poisoned"))?
            .take()
        {
            return Err(VeinError::resource_exhausted(
                "query spill disk",
                requested.into(),
                limit.into(),
            ));
        }
        if self.state.manager.cancellation.is_cancelled() {
            return Err(VeinError::cancelled());
        }
        let mut writer = writer;
        writer
            .flush()
            .map_err(|error| VeinError::internal(format!("flush spill run: {error}")))?;
        drop(writer);
        tracing::debug!(target: "vein.audit", event = "spill_run_committed",
            run_bytes = self.state.bytes.load(Ordering::Acquire),
            spill_disk_used_bytes = self.state.manager.disk_used.load(Ordering::Acquire),
            spill_disk_peak_bytes = self.state.manager.disk_peak.load(Ordering::Acquire),
            spill_disk_limit_bytes = self.state.manager.disk_limit, "spill_run_committed");
        Ok(SpillRun { state: self.state })
    }
}

/// A committed run. Clones share cleanup and disk accounting until last drop.
#[derive(Clone)]
pub(crate) struct SpillRun {
    pub(super) state: Arc<SpillRunInner>,
}

impl std::fmt::Debug for SpillRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillRun")
            .field("bytes", &self.bytes())
            .finish_non_exhaustive()
    }
}

impl SpillRun {
    pub(crate) fn open(&self) -> Result<Box<dyn SpillStream>> {
        if self.state.manager.cancellation.is_cancelled() {
            return Err(VeinError::cancelled());
        }
        self.state.manager.storage.open(&self.state.id)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.state.bytes.load(Ordering::Acquire)
    }

}

impl Drop for SpillRunInner {
    fn drop(&mut self) {
        if self.deleted.swap(true, Ordering::AcqRel) {
            return;
        }
        match self.manager.storage.remove(&self.id) {
            Ok(()) => {
                let run_bytes = self.bytes.load(Ordering::Acquire);
                self.manager.release_disk(run_bytes);
                tracing::debug!(target: "vein.audit", event = "spill_run_removed", run_bytes,
                    spill_disk_used_bytes = self.manager.disk_used.load(Ordering::Acquire),
                    spill_disk_peak_bytes = self.manager.disk_peak.load(Ordering::Acquire),
                    spill_disk_limit_bytes = self.manager.disk_limit, "spill_run_removed");
            }
            Err(error) => tracing::warn!(target: "vein.audit", event = "spill_run_cleanup_failed",
                error = %error, "failed to remove spill run"),
        }
    }
}
