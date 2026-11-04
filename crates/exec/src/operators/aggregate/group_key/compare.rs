//! Null-aware equality and borrowed key-value access.

use arrow::array::Array;

use super::*;

impl GroupKeyColumn {
    pub(in crate::operators::aggregate) fn dictionary_ids_equal(&self, left: usize, right: usize) -> bool {
        self.dictionary_value(left) == self.dictionary_value(right)
    }

    pub(in crate::operators::aggregate) fn value(&self, row: usize) -> KeyValueRef<'_> {
        match self {
            Self::Date32(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Date32(values) => KeyValueRef::Date32(values.value(row)),
            Self::Int8(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Int8(values) => KeyValueRef::Int64(i64::from(values.value(row))),
            Self::Int16(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Int16(values) => KeyValueRef::Int64(i64::from(values.value(row))),
            Self::Int32(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Int32(values) => KeyValueRef::Int64(i64::from(values.value(row))),
            Self::Int64(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Int64(values) => KeyValueRef::Int64(values.value(row)),
            Self::UInt8(values) if values.is_null(row) => KeyValueRef::Null,
            Self::UInt8(values) => KeyValueRef::UInt64(values.value(row) as u64),
            Self::UInt16(values) if values.is_null(row) => KeyValueRef::Null,
            Self::UInt16(values) => KeyValueRef::UInt64(values.value(row) as u64),
            Self::UInt32(values) if values.is_null(row) => KeyValueRef::Null,
            Self::UInt32(values) => KeyValueRef::UInt64(values.value(row) as u64),
            Self::UInt64(values) if values.is_null(row) => KeyValueRef::Null,
            Self::UInt64(values) => KeyValueRef::UInt64(values.value(row)),
            Self::Decimal128(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Decimal128(values) => KeyValueRef::Decimal128(values.value(row)),
            Self::Decimal256(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Decimal256(values) => KeyValueRef::Decimal256(values.value(row)),
            Self::Utf8(values) if values.is_null(row) => KeyValueRef::Null,
            Self::Utf8(values) => KeyValueRef::Utf8(values.value(row)),
            Self::DictionaryUtf8(keys, _) if keys.keys().is_null(row) => KeyValueRef::Null,
            Self::DictionaryUtf8(keys, values) => {
                let value = keys.keys().value(row) as usize;
                if values.is_null(value) {
                    KeyValueRef::Null
                } else {
                    KeyValueRef::Utf8(values.value(value))
                }
            }
            Self::View(view) => view.value(row),
        }
    }

    pub(in crate::operators::aggregate) fn rows_equal(&self, left: usize, other: &Self, right: usize) -> bool {
        if let (Some(left), Some(right)) = (self.int64_value(left), other.int64_value(right)) {
            return left == right;
        }
        self.value(left) == other.value(right)
    }

    fn int64_value(&self, row: usize) -> Option<Option<i64>> {
        match self {
            Self::Int64(values) => Some((!values.is_null(row)).then(|| values.value(row))),
            Self::View(view) => match view.value(row) {
                KeyValueRef::Int64(value) => Some(Some(value)),
                KeyValueRef::Null => Some(None),
                _ => None,
            },
            _ => None,
        }
    }
}
