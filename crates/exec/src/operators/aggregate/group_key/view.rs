//! Typed access to source-backed aggregate key columns.

use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use common::Result;

use crate::pipeline::DataChunkView;

use super::super::KeyValueRef;
use super::GroupKeyColumn;

/// Keeps the zero-copy row map and resolves its source arrays to typed accessors once.
#[derive(Clone)]
pub(in crate::operators::aggregate) struct ViewKeyColumn {
    view: DataChunkView,
    sources: Vec<GroupKeyColumn>,
}

impl ViewKeyColumn {
    pub(super) fn new(view: DataChunkView) -> Result<Self> {
        let sources = view
            .source_arrays_for_column(0)?
            .iter()
            .map(GroupKeyColumn::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { view, sources })
    }

    pub(super) fn len(&self) -> usize {
        self.view.num_rows()
    }

    pub(in crate::operators::aggregate) fn source_arrays_for_column(
        &self,
        column: usize,
    ) -> Result<&[ArrayRef]> {
        self.view.source_arrays_for_column(column)
    }

    pub(in crate::operators::aggregate) fn resolve(
        &self,
        column: usize,
        row: usize,
    ) -> Result<Option<(&ArrayRef, usize)>> {
        self.view.resolve(column, row)
    }

    pub(super) fn source_row(&self, row: usize) -> Result<Option<(usize, usize)>> {
        self.view.source_row(0, row)
    }

    pub(super) fn value(&self, row: usize) -> KeyValueRef<'_> {
        let Some((source, source_row)) = self
            .source_row(row)
            .expect("aggregate group-key view rows are validated")
        else {
            return KeyValueRef::Null;
        };
        self.sources
            .get(source)
            .expect("aggregate group-key source index is validated")
            .value(source_row)
    }
}

pub(super) fn supports(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
    ) || matches!(data_type, DataType::Dictionary(key, value)
        if key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8)
}
