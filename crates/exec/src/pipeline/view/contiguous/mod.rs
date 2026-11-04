//! Borrowed-layout fast paths shared by expression consumers.
use super::{DataChunkView, ArrayRef, Result, VeinError};

impl DataChunkView {
    /// Returns a shared Arrow slice only when the active mapping proves contiguity.
    pub(crate) fn contiguous_column_slice(&self, index: usize) -> Result<Option<ArrayRef>> {
        let column = self.columns.get(index)
            .ok_or_else(|| VeinError::internal("contiguous column index is out of bounds"))?;
        let Some((source, start, len)) = column.mapping.contiguous_source_range(&self.selection) else {
            return Ok(None);
        };
        let array = column.arrays.get(source)
            .ok_or_else(|| VeinError::internal("contiguous column source is out of bounds"))?;
        Ok(Some(array.slice(start, len)))
    }
}
