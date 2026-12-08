//! Coordinates one file through Parquet preparation, pruning, and streaming.

mod audit;
mod predicates;
mod prepare;
mod pruning;
mod run;
mod strategy;

use std::sync::Arc;

use exec::operators::source::scan::{ScanFile, ScanRequest};

use crate::scan::parquet::batch_size::RowGroupBatchSizePolicy;
use crate::scan::parquet::predicate::AdaptiveFilterOrder;
use crate::scan::parquet::reader::ParquetIoBackend;

pub(super) use run::execute;

pub(super) struct FileExecution<'a, 'q> {
    pub(super) request: &'a ScanRequest<'q>,
    pub(super) file: &'q ScanFile,
    pub(super) adaptive_order: &'a mut Option<Arc<AdaptiveFilterOrder>>,
    pub(super) io_backend: ParquetIoBackend,
    pub(super) batch_size_policy: &'a RowGroupBatchSizePolicy,
    pub(super) batch_rows_override: Option<&'a str>,
}
