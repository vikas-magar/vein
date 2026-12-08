//! Arrow IPC runs used by the external hash join.
//!
//! The in-memory path retains reference-backed views. A spill run is the
//! explicit materialization boundary: it writes selected payload rows together
//! with the hash produced by the canonical join-key encoder. Repartitioning
//! uses that saved hash, so it does not decode keys just to route runs.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::ipc::reader::FileReader;
use common::Result;
use error::VeinError;

use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use crate::pipeline::view::ViewMemoryLease;
use crate::spill::SpillStream;

mod config;
mod partition;
mod writer;
#[cfg(test)]
mod tests;

pub(crate) use config::JoinSpillExecutionConfig;
pub(crate) use partition::JoinPartitionCursor;
pub(crate) use writer::{JoinSpillRun, JoinSpillSchema, JoinSpillWriter};

fn select_rows(batch: &DataChunkView, rows: &[usize], schema: &JoinSpillSchema) -> Result<DataChunkView> {
    batch
        .select_logical_rows(rows)?
        .with_schema(Arc::clone(schema.run_schema()))
}

/// Removes the routing hash and returns a reference-backed payload view. The
/// decoded arrays are leased to the query tracker and remain charged when
/// composed output views keep them alive.
pub(crate) fn payload_view(
    batch: DataChunkView,
    schema: &JoinSpillSchema,
    tracker: &QueryMemoryTracker,
) -> Result<DataChunkView> {
    let view = batch
        .project(&(0..schema.payload_columns()).collect::<Vec<_>>())?
        .with_schema(Arc::clone(schema.payload_schema()))?;
    retain_view_arrays(view, tracker, "join spill arrays")
}

fn retain_view_arrays(
    mut view: DataChunkView,
    tracker: &QueryMemoryTracker,
    resource: &'static str,
) -> Result<DataChunkView> {
    let leases = view
        .source_array_memory_sizes()?
        .into_iter()
        .map(|(identity, bytes)| {
            let lease: Arc<dyn ViewMemoryLease> =
                tracker.lease_retained_array(identity, bytes, resource)?;
            Ok((identity, lease))
        })
        .collect::<Result<HashMap<_, _>>>()?;
    view.attach_memory_leases(&leases);
    Ok(view)
}

pub(crate) fn open_reader(run: &JoinSpillRun) -> Result<FileReader<Box<dyn SpillStream>>> {
    let stream = run.run.open()?;
    FileReader::try_new(stream, None).map_err(|error| spill_error("read join IPC run", error))
}

fn spill_error(action: &str, error: impl std::fmt::Display) -> VeinError {
    VeinError::internal(format!("{action}: {error}"))
}
