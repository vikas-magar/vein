use super::support::*;
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::DataType;
use common::arrow::SelectionVector;
use common::protocol::{SortKey, SortPlan};
use crate::pipeline::DataChunkView;
use std::sync::Arc;

#[test]
fn sort_resumes_and_orders_nulls_and_duplicate_keys() {
    let (_, output) = execute(
        plan(0, false),
        None,
        vec![
            view(vec![Some(2), None, Some(1)]),
            view(vec![Some(1), Some(2)]),
        ],
        config(1, 2),
    )
        .expect("resumable sort");
    let values = output.iter().flat_map(read_ints).collect::<Vec<_>>();
    assert_eq!(values, vec![Some(1), Some(1), Some(2), Some(2), None]);
}

#[test]
fn sort_preserves_helper_projection_without_gathering_payload_arrays() {
    use arrow::array::Int64Array;
    use common::arrow::SelectionVector;
    use std::sync::Arc;

    let key: arrow::array::ArrayRef = Arc::new(Int64Array::from(vec![Some(3), Some(1), Some(2)]));
    let payload: arrow::array::ArrayRef =
        Arc::new(Int64Array::from(vec![Some(30), Some(10), Some(20)]));
    let input = crate::pipeline::test_support::selected_view(
        vec![Arc::clone(&key), Arc::clone(&payload)],
        SelectionVector::new_sparse(vec![2, 0]),
    );
    let (_, outputs) =
        execute_projected(plan(0, false), None, Some(1), 2, vec![input], config(2, 2))
            .expect("projected sort");
    assert!(outputs.iter().all(|batch| batch.num_columns() == 1));
    let (output_array, _) = read_array(&outputs[0], 0, 0);
    assert!(
        Arc::ptr_eq(&key, &output_array),
        "sort output shares the source Arrow array"
    );
}

#[test]
fn sort_orders_multiple_keys_and_null_extended_rows() {
    let first_key: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(1), Some(2), Some(99)]));
    let first_tie: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), Some(9), Some(1), Some(99)]));
    let second_key: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(2)]));
    let second_tie: ArrayRef = Arc::new(Int64Array::from(vec![Some(9), Some(3)]));
    let plan = SortPlan {
        keys: vec![
            SortKey { column: 0, ascending: true, nulls_first: false },
            SortKey { column: 1, ascending: false, nulls_first: false },
        ],
        limit: None,
    };
    let first = crate::pipeline::test_support::selected_view(
        vec![Arc::clone(&first_key), Arc::clone(&first_tie)],
        SelectionVector::new_sparse(vec![0, 1, 2]),
    );
    let second = crate::pipeline::test_support::dense_view(vec![second_key, second_tie]);

    let (_, output) = execute_projected(plan, None, None, 2, vec![first, second], config(2, 2))
        .expect("multi-key sort over selected rows");
    let rows = output.iter().flat_map(|batch| (0..batch.num_rows()).map(|row| {
        let read = |column| {
            let (array, index) = batch.resolve(column, row).unwrap().unwrap();
            let values = array.as_any().downcast_ref::<Int64Array>().unwrap();
            values.is_valid(index).then(|| values.value(index))
        };
        (read(0), read(1))
    })).collect::<Vec<_>>();
    assert_eq!(rows, vec![
        (Some(1), Some(9)), (Some(2), Some(3)), (Some(2), Some(3)),
        (Some(2), Some(1)), (None, Some(9)),
    ]);
}

#[test]
fn sparse_sort_views_keep_payload_arrays_shared() {
    let key_a: ArrayRef = Arc::new(Int64Array::from(vec![Some(4), Some(99), Some(1)]));
    let payload_a: ArrayRef = Arc::new(Int64Array::from(vec![Some(40), Some(990), Some(10)]));
    let key_b: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), Some(2)]));
    let payload_b: ArrayRef = Arc::new(Int64Array::from(vec![Some(30), Some(20)]));
    let inputs = vec![
        crate::pipeline::test_support::selected_view(
            vec![Arc::clone(&key_a), Arc::clone(&payload_a)],
            SelectionVector::new_sparse(vec![0, 2]),
        ),
        crate::pipeline::test_support::dense_view(vec![Arc::clone(&key_b), Arc::clone(&payload_b)]),
    ];
    let (_, output) = execute_projected(plan(0, false), None, None, 2, inputs, config(2, 2))
        .expect("sort sparse views without materializing payload columns");
    let rows = output.iter().flat_map(|batch| (0..batch.num_rows()).map(|row| {
        let read = |column| {
            let (array, index) = batch.resolve(column, row).unwrap().unwrap();
            let values = array.as_any().downcast_ref::<Int64Array>().unwrap();
            assert!(Arc::ptr_eq(array, &payload_a) || Arc::ptr_eq(array, &payload_b) || column == 0);
            values.value(index)
        };
        (read(0), read(1))
    })).collect::<Vec<_>>();
    assert_eq!(rows, vec![(1, 10), (2, 20), (3, 30), (4, 40)]);
}

#[test]
fn null_extended_sort_rows_obey_configured_null_order() {
    for (nulls_first, expected) in [
        (true, vec![None, Some(1), Some(2)]),
        (false, vec![Some(1), Some(2), None]),
    ] {
        let nulls = DataChunkView::nulls(&[DataType::Int64], 1).expect("null extension view");
        let (_, output) = execute(
            plan(0, nulls_first), None,
            vec![view(vec![Some(2), Some(1)]), nulls], config(2, 2),
        ).expect("sort null-extended input");
        assert_eq!(output.iter().flat_map(read_ints).collect::<Vec<_>>(), expected);
    }
}
