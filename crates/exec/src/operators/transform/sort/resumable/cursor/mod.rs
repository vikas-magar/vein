use super::{config::SortExecutionConfig, merge_sort::MergeSortCursor};
use crate::memory::{MemoryReservation, QueryMemoryTracker};
use crate::operators::transform::sort::RowRef;
use crate::operators::transform::sort::top_n_heap::{BoundedTopN, TopNChange};
use crate::operators::transform::sort::view_order::ViewRowOrder;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::OperatorStep;
use common::protocol::{LimitSpec, SortPlan};
use common::{Result, VeinError};
use std::mem::size_of;
use std::num::NonZeroUsize;

mod index;
mod output;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CursorPhase {
    Indexing,
    Ordering,
    Emitting,
    Finished,
}

/// Owns reference-backed input and resumes row indexing, ordering and emission.
pub(super) struct SortOutputCursor {
    chunks: Vec<Option<DataChunkView>>,
    output_columns: Option<usize>,
    config: SortExecutionConfig,
    tracker: QueryMemoryTracker,
    ordering: ViewRowOrder,
    phase: CursorPhase,
    input_chunk: usize,
    input_row: usize,
    order: Vec<RowRef>,
    top_n: Option<BoundedTopN<RowRef>>,
    top_n_references: Vec<usize>,
    sorter: Option<MergeSortCursor<RowRef>>,
    output_offset: usize,
    output_end: usize,
    index_memory: MemoryReservation,
    scratch_memory: MemoryReservation,
    scratch_bytes: usize,
    retained_workspace: Option<MemoryReservation>,
}

impl SortOutputCursor {
    pub(super) fn with_workspace(mut self, workspace: MemoryReservation) -> Self {
        self.retained_workspace = Some(workspace);
        self
    }
    pub(super) fn new(
        plan: SortPlan,
        output_columns: Option<usize>,
        limit: Option<LimitSpec>,
        input: Vec<DataChunkView>,
        tracker: QueryMemoryTracker,
        config: SortExecutionConfig,
    ) -> Result<Self> {
        let ordering = ViewRowOrder::new(&plan, tracker.clone())?;
        let output_start = limit
            .map(|limit| usize::try_from(limit.offset).unwrap_or(usize::MAX))
            .unwrap_or(0);
        let output_end = limit
            .map(|limit| {
                usize::try_from(limit.offset.saturating_add(limit.count)).unwrap_or(usize::MAX)
            })
            .unwrap_or(usize::MAX);
        let capacity = limit.map(|limit| {
            if limit.count == 0 {
                0
            } else {
                usize::try_from(limit.offset.saturating_add(limit.count)).unwrap_or(usize::MAX)
            }
        });
        let chunks = input.into_iter().map(Some).collect::<Vec<_>>();
        if let Some(width) = output_columns {
            if chunks
                .iter()
                .flatten()
                .any(|view| width > view.num_columns())
            {
                return Err(VeinError::planning(
                    "ORDER output width exceeds the sort input schema",
                    None,
                ));
            }
        }
        let zero_limit = capacity == Some(0);
        Ok(Self {
            top_n: capacity.map(BoundedTopN::new),
            top_n_references: vec![0; chunks.len()],
            index_memory: tracker.reserve(0, "sort row references")?,
            scratch_memory: tracker.reserve(0, "sort merge scratch")?,
            chunks,
            output_columns,
            config,
            tracker,
            ordering,
            phase: if zero_limit {
                CursorPhase::Emitting
            } else {
                CursorPhase::Indexing
            },
            input_chunk: 0,
            input_row: 0,
            order: Vec::new(),
            sorter: None,
            output_offset: if zero_limit { 0 } else { output_start },
            output_end: if zero_limit { 0 } else { output_end },
            scratch_bytes: 0,
            retained_workspace: None,
        })
    }

    pub(super) fn step(&mut self) -> Result<OperatorStep<()>> {
        self.tracker.check_cancelled()?;
        match self.phase {
            CursorPhase::Indexing => {
                self.index_rows(self.config.work_quantum())?;
                Ok(OperatorStep::Runnable)
            }
            CursorPhase::Ordering => {
                self.order_rows(self.config.work_quantum())?;
                Ok(OperatorStep::Runnable)
            }
            CursorPhase::Emitting => match self.next_batch()? {
                Some(output) => Ok(OperatorStep::Output(output)),
                None => {
                    self.phase = CursorPhase::Finished;
                    Ok(OperatorStep::Finished)
                }
            },
            CursorPhase::Finished => Ok(OperatorStep::Finished),
        }
    }
}
