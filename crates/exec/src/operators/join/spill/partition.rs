mod batch;
mod step;
#[cfg(test)]
mod tests;
mod workspace;

use arrow::ipc::reader::FileReader;
use common::Result;
use error::VeinError;

use super::{JoinSpillExecutionConfig, JoinSpillRun, JoinSpillSchema, JoinSpillWriter};
use crate::memory::QueryMemoryTracker;
use crate::spill::SpillStream;
use batch::PartitionBatch;
use workspace::PartitionWorkspace;

/// Hash-bit partition pass; retains parent runs until both children commit.
pub(crate) struct JoinPartitionCursor {
    schema: JoinSpillSchema,
    tracker: QueryMemoryTracker,
    runs: Vec<JoinSpillRun>,
    run_index: usize,
    reader: Option<FileReader<Box<dyn SpillStream>>>,
    batch: Option<PartitionBatch>,
    writers: [Option<JoinSpillWriter>; 2],
    children: [Option<JoinSpillRun>; 2],
    finish_side: usize,
    workspace: Option<PartitionWorkspace>,
    bit: u32,
    finished: bool,
    failed: bool,
    #[cfg(test)]
    rows_processed_last_step: usize,
}

impl JoinPartitionCursor {
    pub(crate) fn new(
        runs: &[JoinSpillRun],
        schema: JoinSpillSchema,
        tracker: QueryMemoryTracker,
        bit: u32,
        config: JoinSpillExecutionConfig,
    ) -> Result<Self> {
        if bit >= u64::BITS {
            return Err(VeinError::resource_exhausted(
                "join spill partition depth",
                u128::from(bit) + 1,
                u128::from(u64::BITS),
            ));
        }
        tracker.check_cancelled()?;
        let workspace = PartitionWorkspace::new(&tracker, config.rows_per_step().get())?;
        let writers = [
            Some(JoinSpillWriter::new(tracker.clone(), schema.clone())?),
            Some(JoinSpillWriter::new(tracker.clone(), schema.clone())?),
        ];
        Ok(Self {
            schema,
            tracker,
            runs: runs.to_vec(),
            run_index: 0,
            reader: None,
            batch: None,
            writers,
            children: [None, None],
            finish_side: 0,
            workspace: Some(workspace),
            bit,
            finished: false,
            failed: false,
            #[cfg(test)]
            rows_processed_last_step: 0,
        })
    }
}
