//! Format-neutral scan-provider contract.

use catalog::DataFileFormatId;
use common::Result;
use common::protocol::{DataSource, FileScanTask};

use types::ColumnId;

use super::{ScanPlanningRequest, ScanRequest};

/// Executes a file scan for one registered physical data format.
///
/// Implementations own format-specific metadata interpretation and decoding.
/// They expose lazy cursors over reference-backed views, retaining pending I/O.
pub trait ScanProvider: Send + Sync {
    /// Returns the open identifier used to register this provider.
    fn format_id(&self) -> &DataFileFormatId;

    /// Plans provider-defined scan units; the default schedules one unit per file.
    fn plan_work_units(&self, request: ScanPlanningRequest<'_>) -> Result<Vec<DataSource>> {
        Ok(super::split_scan_by_file(&DataSource::File(request.scan.clone())))
    }

    /// Reports whether runtime filters can be pushed into this source format.
    fn supports_runtime_filter_pushdown(&self, _scan: &FileScanTask, _columns: &[ColumnId]) -> bool {
        false
    }

    /// Opens a lazy cursor; no downstream operator or client is owned by the provider.
    fn open<'a>(&'a self, request: ScanRequest<'a>) -> super::ScanCursor<'a>;

}
