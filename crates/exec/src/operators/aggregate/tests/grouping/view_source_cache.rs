//! Typed access to source-backed string grouping keys.

use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray};
use common::arrow::SelectionVector;
use hashbrown::DefaultHashBuilder;

use crate::pipeline::{DataChunkView, ViewColumnRef, ViewInputRows};
use super::*;

#[test]
fn mapped_string_key_cache_preserves_nulls_and_hashes_without_gathering() {
    let source: ArrayRef = Arc::new(StringArray::from(vec![
        Some("cedar"), None, Some("birch"), Some("oak"),
    ]));
    let input = crate::pipeline::test_support::dense_view(vec![Arc::clone(&source)]);
    let mapped = DataChunkView::combine(
        &[ViewInputRows {
            view: &input,
            rows: &[Some(2), Some(1), None, Some(0), Some(2)],
        }],
        &[ViewColumnRef { input: 0, column: 0 }],
    )
        .expect("compose string-key view");
    let key = GroupKeyColumn::from_view(mapped.clone()).expect("typed string view");

    assert!(matches!(key.value(0), KeyValueRef::Utf8("birch")));
    assert!(matches!(key.value(1), KeyValueRef::Null));
    assert!(matches!(key.value(2), KeyValueRef::Null));
    assert!(matches!(key.value(3), KeyValueRef::Utf8("cedar")));
    assert!(key.rows_equal(0, &key, 4));
    assert!(key.rows_equal(1, &key, 2));

    let materialized = GroupKeyColumn::new(&mapped.materialize_column(0).expect("materialize reference"))
        .expect("typed materialized string key");
    let builder = DefaultHashBuilder::default();
    let mut mapped_hashers = (0..key.len()).map(|_| builder.build_hasher()).collect::<Vec<_>>();
    let mut materialized_hashers = (0..key.len()).map(|_| builder.build_hasher()).collect::<Vec<_>>();
    let selection = SelectionVector::new_dense(key.len());
    key.hash_batch(0, &selection, &[0], 1, &mut mapped_hashers);
    materialized.hash_batch(0, &selection, &[0], 1, &mut materialized_hashers);

    assert_eq!(
        mapped_hashers.iter().map(Hasher::finish).collect::<Vec<_>>(),
        materialized_hashers.iter().map(Hasher::finish).collect::<Vec<_>>(),
    );
    assert!(key.source_arrays().expect("retained sources").iter().any(|array| {
        Arc::ptr_eq(array, &source)
    }));
}
