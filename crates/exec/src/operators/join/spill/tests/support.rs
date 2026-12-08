use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, UInt64Array};
use arrow::datatypes::DataType;
use common::Result;
use common::cancellation::CancellationToken;

use crate::memory::{ExecutionResourceLimits, QueryMemoryTracker};
use crate::operators::join::HashTable;
use crate::operators::join::JoinKeys;
use crate::operators::join::spill::{JoinSpillRun, JoinSpillSchema, JoinSpillWriter, open_reader};
use crate::pipeline::DataChunkView;

pub(super) fn view(values: &[i64]) -> DataChunkView {
    crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from(values.to_vec())) as ArrayRef
    ])
}

pub(super) fn tracker() -> QueryMemoryTracker {
    QueryMemoryTracker::unlimited(CancellationToken::new())
}

pub(super) fn limited_tracker(memory_bytes: usize, spill_bytes: u64) -> QueryMemoryTracker {
    QueryMemoryTracker::with_resource_limits(
        ExecutionResourceLimits::new(memory_bytes, spill_bytes),
        CancellationToken::new(),
    )
}

pub(super) fn schema() -> JoinSpillSchema {
    JoinSpillSchema::new(&[DataType::Int64])
}

pub(super) fn source_run(
    tracker: &QueryMemoryTracker,
    schema: &JoinSpillSchema,
    values: &[i64],
) -> Result<JoinSpillRun> {
    let input = view(values);
    let mut writer = JoinSpillWriter::new(tracker.clone(), schema.clone())?;
    writer.push(&input, &JoinKeys::new(vec![0]))?;
    writer.finish()
}

pub(super) fn hashes(run: &JoinSpillRun, schema: &JoinSpillSchema) -> Vec<u64> {
    let reader = open_reader(run).expect("open join spill run");
    reader
        .map(|batch| {
            let batch = batch.expect("decode join spill batch");
            let hashes = batch
                .column(schema.payload_schema().fields().len())
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("saved hash is UInt64");
            hashes.values().to_vec()
        })
        .flatten()
        .collect()
}

pub(super) fn expected_hashes(values: &[i64]) -> Vec<u64> {
    let input = view(values);
    HashTable::hashes_for_view(&input, &JoinKeys::new(vec![0]))
        .expect("compute canonical test hashes")
}
