//! Blocking global ordering that retains Arrow buffers through resumable output.

mod resumable;
mod spill;
mod spill_cursor;
mod spill_merge;
mod top_n_heap;
mod view_order;

use spill::HeapSize;
use view_order::ViewRowOrder;

pub use resumable::{SortExecutionConfig, SortPipelineState};

const OUTPUT_BATCH_ROWS: usize = 8192;
const SPILL_MERGE_FAN_IN: usize = 32;
const DEFAULT_SORT_WORK_QUANTUM: usize = 256;

/// A row's location in the retained input chunks.
#[derive(Clone, Copy)]
pub(super) struct RowRef {
    chunk: usize,
    row: usize,
}

impl HeapSize for RowRef {
    fn heap_size(&self) -> usize {
        0
    }
}
