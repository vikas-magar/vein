use arrow::array::{Array, ArrayRef, UInt64Array};
use common::Result;
use error::VeinError;

use crate::operators::join::spill::JoinSpillSchema;
use crate::pipeline::DataChunkView;

pub(super) struct PartitionBatch {
    pub(super) view: DataChunkView,
    hashes: ArrayRef,
    pub(super) next_row: usize,
}

impl PartitionBatch {
    pub(super) fn new(view: DataChunkView, schema: &JoinSpillSchema) -> Result<Self> {
        let hashes = view.materialize_column(schema.payload_columns())?;
        if hashes.as_any().downcast_ref::<UInt64Array>().is_none() {
            return Err(VeinError::internal("join spill hash column is not UInt64"));
        }
        Ok(Self { view, hashes, next_row: 0 })
    }

    pub(super) fn hashes(&self) -> &UInt64Array {
        self.hashes.as_any().downcast_ref::<UInt64Array>()
            .expect("hash array validated when partition batch was created")
    }
}
