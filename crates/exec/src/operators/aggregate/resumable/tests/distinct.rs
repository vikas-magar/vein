use super::support::execute;
use super::*;
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use std::collections::BTreeMap;

#[test]
fn distinct_finalization_merges_worker_sets_and_ignores_null_arguments() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("value", DataType::Int64, true),
    ]));
    let plan = AggregatePlan {
        groups: 1,
        estimated_groups: None,
        grouping_sets: None,
        emit_empty_group_on_empty_input: true,
        aggs: vec![AggOpCode::CountDistinct],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Int64, VeinDataType::Int64],
    };
    let batch = |values: Vec<Option<i64>>| {
        crate::pipeline::test_support::dense_view(vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(2), None])) as ArrayRef,
            Arc::new(Int64Array::from(values)) as ArrayRef,
        ])
    };
    let (_, output) = execute(
        plan,
        Arc::clone(&schema),
        schema,
        vec![
            vec![batch(vec![Some(7), Some(7), None, None])],
            vec![batch(vec![Some(7), Some(9), Some(8), Some(3)])],
        ],
    )
        .expect("merge distinct state across local workers");

    let mut actual = BTreeMap::new();
    for batch in output {
        let keys = crate::pipeline::test_support::materialized_column::<Int64Array>(&batch, 0);
        let counts = crate::pipeline::test_support::materialized_column::<Int64Array>(&batch, 1);
        for row in 0..batch.num_rows() {
            actual.insert(keys.is_valid(row).then(|| keys.value(row)), counts.value(row));
        }
    }
    assert_eq!(actual.len(), 3, "equal groups from workers merge before DISTINCT output");
    assert_eq!(actual, BTreeMap::from([(None, 1), (Some(1), 2), (Some(2), 1)]));
}
