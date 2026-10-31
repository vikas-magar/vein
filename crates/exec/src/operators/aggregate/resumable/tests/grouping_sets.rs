use super::support::execute;
use super::*;
use arrow::array::{Array, ArrayRef, DictionaryArray, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};

#[test]
fn dictionary_nulls_and_grouping_set_identity_survive_resumable_finalization() {
    let input_schema = Arc::new(Schema::new(vec![
        Field::new(
            "key",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new("value", DataType::Int64, true),
    ]));
    let output_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("count", DataType::Int64, false),
    ]));
    let plan = AggregatePlan {
        groups: 1,
        estimated_groups: None,
        grouping_sets: Some(vec![vec![0], vec![]]),
        emit_empty_group_on_empty_input: true,
        aggs: vec![AggOpCode::Count],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Utf8, VeinDataType::Int64],
    };
    let key = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(0)]),
        Arc::new(StringArray::from(vec![Some("a"), None])),
    )
        .expect("dictionary input");
    let input = crate::pipeline::test_support::dense_view(vec![
        Arc::new(key) as ArrayRef,
        Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
    ]);
    let (_, output) = execute(plan, input_schema, output_schema, vec![vec![input]])
        .expect("finalize dictionary groups and rollup");

    let keys = crate::pipeline::test_support::materialized_column::<StringArray>(&output[0], 0);
    let counts = crate::pipeline::test_support::materialized_column::<Int64Array>(&output[0], 1);
    let mut actual = (0..output[0].num_rows())
        .map(|row| (keys.is_valid(row).then(|| keys.value(row).to_owned()), counts.value(row)))
        .collect::<Vec<_>>();
    actual.sort();
    assert_eq!(actual, vec![(None, 2), (None, 4), (Some("a".to_owned()), 2)]);
}
