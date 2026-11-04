use std::collections::HashMap;
use std::mem::size_of;

use common::{Result, VeinError};

use crate::memory::{MemoryReservation, QueryMemoryTracker};
use crate::pipeline::DataChunkView;

const MAX_ROWS_PER_BATCH: usize = 256;
const MEMORY_BUDGET_DIVISOR: usize = 8;
const MAX_BATCH_SOURCE_BYTES: usize = 64 * 1024;

/// Holds a bounded set of row views until one IPC record batch can be emitted.
/// Composed views retain Arrow arrays; only the IPC writer materializes payloads.
pub(super) struct SpillViewBatch {
    views: Vec<DataChunkView>,
    rows: usize,
    source_bytes: HashMap<usize, usize>,
    reservation: Option<MemoryReservation>,
}

impl SpillViewBatch {
    pub(super) fn new() -> Self {
        Self {
            views: Vec::new(),
            rows: 0,
            source_bytes: HashMap::new(),
            reservation: None,
        }
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub(super) fn target_rows(&self, tracker: &QueryMemoryTracker, columns: usize) -> usize {
        let per_row = size_of::<(usize, usize)>()
            .saturating_add(columns.saturating_mul(size_of::<(u32, u32)>()));
        let per_view = size_of::<DataChunkView>()
            .saturating_add(columns.saturating_mul(size_of::<usize>() * 8));
        let metadata_per_row = per_row.saturating_add(per_view).max(1);
        let metadata_budget = tracker.limit() / MEMORY_BUDGET_DIVISOR;
        let metadata_rows = (metadata_budget / metadata_per_row).max(1);
        let source_bytes = self.source_bytes.values().copied().fold(0usize, usize::saturating_add);
        let bytes_per_row = source_bytes.div_ceil(self.rows.max(1)).max(1);
        let payload_rows = (MAX_BATCH_SOURCE_BYTES / bytes_per_row).max(1);
        metadata_rows.min(payload_rows).min(MAX_ROWS_PER_BATCH)
    }

    pub(super) fn push(
        &mut self,
        view: DataChunkView,
        tracker: &QueryMemoryTracker,
    ) -> Result<()> {
        if view.is_empty() {
            return Ok(());
        }
        let sources = view.source_array_memory_sizes()?;
        let added_sources = sources
            .iter()
            .filter(|(identity, _)| !self.source_bytes.contains_key(identity))
            .count();
        let bytes = Self::metadata_bytes(view.num_rows(), view.num_columns(), added_sources)?;
        match &mut self.reservation {
            Some(reservation) => reservation.grow(bytes, "join spill IPC batch metadata")?,
            None => {
                self.reservation = Some(tracker.reserve(bytes, "join spill IPC batch metadata")?);
            }
        }
        self.views.try_reserve(1).map_err(|error| {
            VeinError::internal(format!("cannot reserve join spill batch views: {error}"))
        })?;
        for (identity, size) in sources {
            self.source_bytes.entry(identity).or_insert(size);
        }
        self.rows = self
            .rows
            .checked_add(view.num_rows())
            .ok_or_else(|| VeinError::internal("join spill batch row count overflow"))?;
        self.views.push(view);
        Ok(())
    }

    pub(super) fn take(&mut self) -> Result<Option<(DataChunkView, MemoryReservation)>> {
        if self.is_empty() {
            return Ok(None);
        }
        let views = std::mem::take(&mut self.views);
        let row_count = std::mem::take(&mut self.rows);
        self.source_bytes.clear();
        let reservation = self
            .reservation
            .take()
            .ok_or_else(|| VeinError::internal("join spill batch has no memory reservation"))?;
        if views.len() == 1 {
            let view = views
                .into_iter()
                .next()
                .ok_or_else(|| VeinError::internal("join spill batch view disappeared"))?;
            return Ok(Some((view, reservation)));
        }

        let columns = views
            .first()
            .ok_or_else(|| VeinError::internal("join spill batch has no views"))?
            .num_columns();
        let mut inputs = Vec::new();
        inputs.try_reserve_exact(views.len()).map_err(|error| {
            VeinError::internal(format!("cannot reserve join spill batch inputs: {error}"))
        })?;
        inputs.extend(views.iter());
        let mut rows = Vec::new();
        rows.try_reserve_exact(row_count).map_err(|error| {
            VeinError::internal(format!("cannot reserve join spill batch rows: {error}"))
        })?;
        for (input, view) in views.iter().enumerate() {
            rows.extend((0..view.num_rows()).map(|row| (input, row)));
        }
        let view = DataChunkView::compose_rows(&inputs, &rows, columns)?;
        Ok(Some((view, reservation)))
    }

    fn metadata_bytes(rows: usize, columns: usize, sources: usize) -> Result<usize> {
        let per_row = size_of::<(usize, usize)>()
            .checked_add(columns.checked_mul(size_of::<(u32, u32)>()).ok_or_else(|| {
                VeinError::internal("join spill batch column metadata overflow")
            })?)
            .ok_or_else(|| VeinError::internal("join spill batch row metadata overflow"))?;
        let per_view = size_of::<DataChunkView>()
            .checked_add(columns.checked_mul(size_of::<usize>() * 8).ok_or_else(|| {
                VeinError::internal("join spill batch view metadata overflow")
            })?)
            .ok_or_else(|| VeinError::internal("join spill batch view metadata overflow"))?;
        rows.checked_mul(per_row)
            .and_then(|bytes| bytes.checked_add(per_view))
            .and_then(|bytes| bytes.checked_add(sources.checked_mul(size_of::<(usize, usize)>())?))
            .ok_or_else(|| VeinError::internal("join spill batch metadata size overflow"))
    }
}
