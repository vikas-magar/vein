use super::SpillReader;
use crate::memory::{MemoryReservation, QueryMemoryTracker};
use crate::operators::transform::sort::resumable::SortExecutionConfig;
use crate::operators::transform::sort::spill::KWayMerge;
use crate::operators::transform::sort::spill_cursor::SpillMergeCursor;
use crate::operators::transform::sort::{RowRef, ViewRowOrder};
use crate::pipeline::DataChunkView;
use crate::spill::SpillRun;
use common::protocol::SortPlan;
use common::{Result, VeinError};
use std::mem::size_of;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Phase {
    Initialize,
    Merge,
    Finished,
}

/// Owns merge readers, heap state, retained input views and output row references.
pub(in crate::operators::transform::sort) struct SortSpillMergeCursor {
    pub(super) runs: Vec<SpillRun>,
    pub(super) next_run: usize,
    pub(super) opening: Option<SpillReader>,
    pub(super) cursors: Vec<SpillMergeCursor>,
    pub(super) snapshots: Vec<DataChunkView>,
    pub(super) heap: KWayMerge<RowRef, (usize, usize)>,
    pub(super) ordering: ViewRowOrder,
    pub(super) tracker: QueryMemoryTracker,
    pub(super) _workspace: MemoryReservation,
    pub(super) rows: Vec<(usize, usize)>,
    pub(super) output_columns: usize,
    pub(super) config: SortExecutionConfig,
    pub(super) sort_columns: Vec<u32>,
    pub(super) schema: Option<Vec<arrow::datatypes::DataType>>,
    pub(super) pending_run: Option<usize>,
    pub(super) phase: Phase,
    pub(super) finish_after_output: bool,
}

impl SortSpillMergeCursor {
    pub(in crate::operators::transform::sort) fn is_initializing(&self) -> bool {
        self.phase == Phase::Initialize
    }

    pub(in crate::operators::transform::sort) fn new(
        runs: &[SpillRun],
        plan: &SortPlan,
        output_columns: usize,
        tracker: &QueryMemoryTracker,
        config: SortExecutionConfig,
    ) -> Result<Self> {
        let workspace = tracker.reserve(
            workspace_bytes(runs.len(), plan.keys.len(), config)?,
            "sort merge workspace",
        )?;
        let mut sort_columns = Vec::new();
        sort_columns.try_reserve_exact(plan.keys.len()).map_err(|error| {
            VeinError::internal(format!("cannot reserve sort merge keys: {error}"))
        })?;
        sort_columns.extend(plan.keys.iter().map(|key| key.column));
        let mut owned_runs = Vec::new();
        owned_runs.try_reserve_exact(runs.len()).map_err(|error| {
            VeinError::internal(format!("cannot reserve sort merge runs: {error}"))
        })?;
        owned_runs.extend(runs.iter().cloned());

        let mut cursors = Vec::new();
        cursors.try_reserve_exact(runs.len()).map_err(|error| {
            VeinError::internal(format!("cannot reserve sort merge cursors: {error}"))
        })?;
        let snapshot_capacity = config.output_batch_rows().get().saturating_add(runs.len());
        let mut snapshots = Vec::new();
        snapshots.try_reserve_exact(snapshot_capacity).map_err(|error| {
            VeinError::internal(format!("cannot reserve sort merge snapshots: {error}"))
        })?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(config.output_batch_rows().get()).map_err(|error| {
            VeinError::internal(format!("cannot reserve sort merge output rows: {error}"))
        })?;

        Ok(Self {
            runs: owned_runs,
            next_run: 0,
            opening: None,
            cursors,
            snapshots,
            heap: KWayMerge::new(tracker)?,
            ordering: ViewRowOrder::new(plan, tracker.clone())?,
            tracker: tracker.clone(),
            _workspace: workspace,
            rows,
            output_columns,
            config,
            sort_columns,
            schema: None,
            pending_run: None,
            phase: Phase::Initialize,
            finish_after_output: false,
        })
    }
}

fn workspace_bytes(run_count: usize, key_count: usize, config: SortExecutionConfig) -> Result<usize> {
    let snapshots = config.output_batch_rows().get().checked_add(run_count)
        .ok_or_else(|| VeinError::internal("sort merge snapshot count overflow"))?;
    let run_slot_bytes = size_of::<SpillRun>()
        .checked_add(size_of::<SpillReader>())
        .and_then(|bytes| bytes.checked_add(size_of::<SpillMergeCursor>()))
        .ok_or_else(|| VeinError::internal("sort merge run size overflow"))?;
    let run_bytes = run_count.checked_mul(run_slot_bytes)
        .ok_or_else(|| VeinError::internal("sort merge workspace size overflow"))?;
    let snapshot_slot_bytes = size_of::<DataChunkView>()
        .checked_add(size_of::<&DataChunkView>())
        .ok_or_else(|| VeinError::internal("sort merge snapshot size overflow"))?;
    let snapshot_bytes = snapshots.checked_mul(snapshot_slot_bytes)
        .ok_or_else(|| VeinError::internal("sort merge snapshot size overflow"))?;
    let row_bytes = config.output_batch_rows().get()
        .checked_mul(size_of::<(usize, usize)>())
        .ok_or_else(|| VeinError::internal("sort merge output size overflow"))?;
    let key_bytes = key_count.checked_mul(size_of::<u32>())
        .ok_or_else(|| VeinError::internal("sort merge key size overflow"))?;
    run_bytes.checked_add(snapshot_bytes)
        .and_then(|bytes| bytes.checked_add(row_bytes))
        .and_then(|bytes| bytes.checked_add(key_bytes))
        .ok_or_else(|| VeinError::internal("sort merge workspace size overflow"))
}
