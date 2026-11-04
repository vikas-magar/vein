use std::hash::{BuildHasher, Hash, Hasher};

use arrow::array::Array;
use arrow::buffer::NullBuffer;
use common::arrow::SelectionVector;

use super::super::GroupKeyColumn;

/// Hashes one direct grouping column without retaining one hasher per row.
pub(in crate::operators::aggregate::group_key) fn hash_single_key_batch<H: BuildHasher>(
    key: &GroupKeyColumn,
    selection: &SelectionVector,
    builder: &H,
    hashes: &mut Vec<u64>,
) -> bool {
    match key {
        GroupKeyColumn::Date32(values) => hash_values(
            selection, values.nulls(), |row| values.value(row), builder, hashes,
        ),
        GroupKeyColumn::Int8(values) => hash_values(
            selection, values.nulls(), |row| i64::from(values.value(row)), builder, hashes,
        ),
        GroupKeyColumn::Int16(values) => hash_values(
            selection, values.nulls(), |row| i64::from(values.value(row)), builder, hashes,
        ),
        GroupKeyColumn::Int32(values) => hash_values(
            selection, values.nulls(), |row| i64::from(values.value(row)), builder, hashes,
        ),
        GroupKeyColumn::Int64(values) => hash_values(
            selection, values.nulls(), |row| values.value(row), builder, hashes,
        ),
        GroupKeyColumn::UInt8(values) => hash_values(
            selection, values.nulls(), |row| u64::from(values.value(row)), builder, hashes,
        ),
        GroupKeyColumn::UInt16(values) => hash_values(
            selection, values.nulls(), |row| u64::from(values.value(row)), builder, hashes,
        ),
        GroupKeyColumn::UInt32(values) => hash_values(
            selection, values.nulls(), |row| u64::from(values.value(row)), builder, hashes,
        ),
        GroupKeyColumn::UInt64(values) => hash_values(
            selection, values.nulls(), |row| values.value(row), builder, hashes,
        ),
        GroupKeyColumn::Decimal128(values) => hash_values(
            selection, values.nulls(), |row| values.value(row), builder, hashes,
        ),
        GroupKeyColumn::Decimal256(values) => hash_values(
            selection, values.nulls(), |row| values.value(row), builder, hashes,
        ),
        GroupKeyColumn::Utf8(values) => hash_values(
            selection, values.nulls(), |row| values.value(row), builder, hashes,
        ),
        GroupKeyColumn::View(_) => hash_view_values(key, selection, builder, hashes),
        GroupKeyColumn::DictionaryUtf8(_, _) => return false,
    }
    true
}

fn hash_view_values<H: BuildHasher>(
    key: &GroupKeyColumn,
    selection: &SelectionVector,
    builder: &H,
    hashes: &mut Vec<u64>,
) {
    for logical_row in 0..selection.size() {
        let row = selection.get_index(logical_row);
        let mut hasher = builder.build_hasher();
        0usize.hash(&mut hasher);
        0u32.hash(&mut hasher);
        super::view::hash_value(key, row, &mut hasher);
        hashes.push(hasher.finish());
    }
}

fn hash_values<T: Hash, H: BuildHasher>(
    selection: &SelectionVector,
    nulls: Option<&NullBuffer>,
    mut value_at: impl FnMut(usize) -> T,
    builder: &H,
    hashes: &mut Vec<u64>,
) {
    for logical_row in 0..selection.size() {
        let row = selection.get_index(logical_row);
        let mut hasher = builder.build_hasher();
        0usize.hash(&mut hasher);
        0u32.hash(&mut hasher);
        if nulls.is_some_and(|validity| !validity.is_valid(row)) {
            Option::<T>::None.hash(&mut hasher);
        } else {
            Some(value_at(row)).hash(&mut hasher);
        }
        hashes.push(hasher.finish());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array};
    use crate::pipeline::DataChunkView;
    use hashbrown::DefaultHashBuilder;
    use std::sync::Arc;

    #[test]
    fn single_int64_hash_matches_columnar_hash_for_sparse_null_keys() {
        let key = GroupKeyColumn::Int64(Int64Array::from(vec![
            Some(8), None, Some(-4), Some(8),
        ]));
        let selection = SelectionVector::new_sparse(vec![3, 1, 2]);
        let builder = DefaultHashBuilder::default();
        let mut optimized = Vec::new();
        assert!(hash_single_key_batch(&key, &selection, &builder, &mut optimized));

        let mut hashers = (0..selection.size())
            .map(|_| builder.build_hasher())
            .collect::<Vec<_>>();
        for hasher in &mut hashers {
            0usize.hash(hasher);
        }
        key.hash_batch(0, &selection, &[0], 1, &mut hashers);
        let expected = hashers.iter().map(Hasher::finish).collect::<Vec<_>>();
        assert_eq!(optimized, expected);
    }

    #[test]
    fn single_view_hash_matches_columnar_hash_for_sparse_null_keys() {
        let view = DataChunkView::from_dense_arrays(vec![Arc::new(Int64Array::from(vec![
            Some(8), None, Some(-4), Some(8),
        ])) as ArrayRef])
            .unwrap();
        let key = GroupKeyColumn::from_view(view).unwrap();
        assert!(key.rows_equal(0, &key, 3));
        assert!(key.rows_equal(1, &key, 1));
        assert!(!key.rows_equal(0, &key, 2));
        let selection = SelectionVector::new_sparse(vec![3, 1, 2]);
        let builder = DefaultHashBuilder::default();
        let mut optimized = Vec::new();
        assert!(hash_single_key_batch(&key, &selection, &builder, &mut optimized));

        let mut hashers = (0..selection.size())
            .map(|_| builder.build_hasher())
            .collect::<Vec<_>>();
        for hasher in &mut hashers {
            0usize.hash(hasher);
        }
        key.hash_batch(0, &selection, &[0], 1, &mut hashers);
        let expected = hashers.iter().map(Hasher::finish).collect::<Vec<_>>();
        assert_eq!(optimized, expected);
    }
}
