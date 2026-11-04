use super::{PendingResult, ResultWait, accounting::Footprint, core::{Core, Entry}};
use crate::pipeline::DataChunkView;
use common::{Result, VeinError};
use std::sync::Arc;

/// Either ownership of output capacity or readiness information for T06.
pub enum Admission {
    /// Credit is retained until publication/fetch or the permit is dropped.
    Ready(ResultPermit),
    /// Retry admission after registering this resource with the scheduler.
    Blocked(ResultWait),
}

/// Capacity for one pending output. Dropping unused credit wakes waiting producers.
pub struct ResultPermit {
    pub(super) core: Arc<Core>,
    pub(super) producer: usize,
    pub(super) active: bool,
}

impl ResultPermit {
    /// Accounts a completed view without publishing it or gathering column data.
    /// Oversized retained arrays and exhausted query budgets return errors, never
    /// an indefinite capacity wait. Oversized backing views are compacted to their
    /// active rows before admission; ordinary views stay zero-copy.
    pub fn prepare(mut self, view: DataChunkView) -> Result<PendingResult> {
        let mut view = view;
        let mut footprint = Footprint::measure(&view)?;
        if footprint.total > self.core.config.max_batch_bytes.get() {
            let original_bytes = footprint.total;
            let (compact, report) = super::compaction::compact(&view)?;
            if let Some(scope) = self.core.query.get() {
                scope.telemetry().record_output_materialized_buffer_bytes(
                    report.gathered_output_buffer_bytes,
                );
            }
            view = compact;
            footprint = Footprint::measure(&view)?;
            tracing::debug!(target: "vein.audit", event = "result_view_compacted",
                rows = view.num_rows(), columns = view.num_columns(), original_retained_bytes = original_bytes,
                compact_retained_bytes = footprint.total, shared_columns = report.shared_columns,
                gathered_columns = report.gathered_columns, "compacted oversized retained source view");
            if footprint.total > self.core.config.max_batch_bytes.get() {
                return Err(VeinError::resource_exhausted("result batch retained footprint after compaction",
                                                         footprint.total as u128, self.core.config.max_batch_bytes.get() as u128));
            }
        }
        let batch = footprint.acquire(view, &self.core.tracker)?;
        {
            let mut state = self.core.lock();
            Core::ensure_open(&state)?;
            state.reserved -= self.core.config.max_batch_bytes.get();
            footprint.retain(&mut state);
            state.pending += 1;
            self.active = false;
        }
        let pending = PendingResult { core: Arc::clone(&self.core), producer: self.producer, entry: Some(Entry { batch, footprint }) };
        self.core.notify_ready();
        Ok(pending)
    }
}

impl Drop for ResultPermit {
    fn drop(&mut self) {
        if self.active {
            {
                let mut state = self.core.lock();
                state.reserved -= self.core.config.max_batch_bytes.get();
                state.producers[self.producer].busy = false;
            }
            self.core.notify_ready();
        }
    }
}
