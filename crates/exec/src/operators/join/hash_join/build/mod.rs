mod input;
mod result;

use arrow::datatypes::DataType;

use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use common::Result;
use error::VeinError;

use super::super::hash_table::{HashTable, JoinKeys};
use super::super::spill::{JoinSpillSchema, JoinSpillWriter};
pub(crate) use result::BuildResult;

/// Collects build-side chunks and publishes a reusable hash table at flush.
pub struct BuildSink {
    table: Option<HashTable>,
    spill_writer: Option<JoinSpillWriter>,
    spill_schema: Option<JoinSpillSchema>,
    spill_backup: Vec<DataChunkView>,
    build_keys: JoinKeys,
    tracker: QueryMemoryTracker,
    /// Rows absorbed, and the time spent hashing and inserting them.
    rows: u64,
    insert_us: u64,
}

impl BuildSink {
    /// A sink that keys each build chunk on `build_keys` and will be probed on
    /// `probe_keys`.
    pub fn new(probe_keys: JoinKeys, build_keys: JoinKeys) -> Self {
        Self::with_memory_tracker(
            probe_keys,
            build_keys,
            QueryMemoryTracker::unlimited(common::cancellation::CancellationToken::new()),
        )
        .expect("unlimited join memory budget must create a build sink")
    }

    /// Create a build sink that charges its index to `tracker`.
    pub fn with_memory_tracker(
        probe_keys: JoinKeys,
        build_keys: JoinKeys,
        tracker: QueryMemoryTracker,
    ) -> Result<Self> {
        let table =
            HashTable::with_memory_tracker(build_keys.clone(), probe_keys, tracker.clone())?;
        Ok(Self {
            table: Some(table),
            spill_writer: None,
            spill_schema: None,
            spill_backup: Vec::new(),
            build_keys,
            tracker,
            rows: 0,
            insert_us: 0,
        })
    }

    /// Create a build sink that falls back to an IPC run when retained build
    /// state exceeds the query's memory budget.
    pub(crate) fn with_spill_support(
        probe_keys: JoinKeys,
        build_keys: JoinKeys,
        build_types: &[DataType],
        tracker: QueryMemoryTracker,
    ) -> Result<Self> {
        let schema = JoinSpillSchema::new(build_types);
        let (table, spill_writer) =
            match HashTable::with_memory_tracker(build_keys.clone(), probe_keys, tracker.clone()) {
                Ok(table) => (Some(table), None),
                Err(VeinError::ResourceExhausted { .. }) => (
                    None,
                    Some(JoinSpillWriter::new(tracker.clone(), schema.clone())?),
                ),
                Err(error) => return Err(error),
            };
        Ok(Self {
            table,
            spill_writer,
            spill_schema: Some(schema),
            spill_backup: Vec::new(),
            build_keys,
            tracker,
            rows: 0,
            insert_us: 0,
        })
    }

    /// How many build rows have been absorbed.
    pub fn rows(&self) -> usize {
        self.rows as usize
    }

    /// The finished table, ready to probe.
    pub fn finish(self) -> HashTable {
        self.table
            .expect("in-memory build sink cannot finish after spilling")
    }

}
