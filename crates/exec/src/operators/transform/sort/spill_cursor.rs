use super::{RowRef, ViewRowOrder};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::{DataChunkView, view::ViewMemoryLease};
use crate::spill::SpillStream;
use arrow::ipc::reader::FileReader;
use common::{Result, VeinError};
use std::{cmp::Ordering, collections::HashMap, sync::Arc};

pub(super) struct SpillMergeCursor {
    pub(super) reader: FileReader<Box<dyn SpillStream>>,
    pub(super) view: DataChunkView,
    pub(super) row: usize,
    pub(super) snapshot: usize,
}

pub(super) fn view_from_spill_batch(
    batch: DataChunkView,
    tracker: &QueryMemoryTracker,
) -> Result<DataChunkView> {
    let mut view = batch;
    let leases = view
        .source_array_memory_sizes()?
        .into_iter()
        .map(|(identity, bytes)| {
            let lease: Arc<dyn ViewMemoryLease> =
                tracker.lease_retained_array(identity, bytes, "sort spill arrays")?;
            Ok((identity, lease))
        })
        .collect::<Result<HashMap<_, _>>>()?;
    view.attach_memory_leases(&leases);
    Ok(view)
}

pub(super) fn compare_spill_rows(
    ordering: &mut ViewRowOrder,
    cursors: &[SpillMergeCursor],
    left: RowRef,
    right: RowRef,
) -> Result<Ordering> {
    let left_view = cursors
        .get(left.chunk)
        .ok_or_else(|| VeinError::internal("sort merge row references a missing run"))?;
    let right_view = cursors
        .get(right.chunk)
        .ok_or_else(|| VeinError::internal("sort merge row references a missing run"))?;
    ordering
        .compare_view_rows(&left_view.view, left.row, &right_view.view, right.row)
        .map(|ordering| ordering.then_with(|| left.chunk.cmp(&right.chunk)).then_with(|| left.row.cmp(&right.row)))
}
