//! Resumable k-way merge over sorted spill runs.

mod cursor;
mod output;
mod step;

pub(in crate::operators::transform::sort) use cursor::SortSpillMergeCursor;

use crate::spill::SpillStream;
use arrow::ipc::reader::FileReader;

pub(super) type SpillReader = FileReader<Box<dyn SpillStream>>;
