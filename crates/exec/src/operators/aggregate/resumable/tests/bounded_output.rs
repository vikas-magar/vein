use super::support::execute;
use super::*;
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};

#[test]
fn grouped_results_are_emitted_in_bounded_views() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let plan = AggregatePlan {
        groups: 1,
        estimated_groups: None,
        grouping_sets: None,
        emit_empty_group_on_empty_input: false,
        aggs: vec![AggOpCode::Count],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Int64, VeinDataType::Int64],
    };
    let rows = AGGREGATE_BATCH_ROWS.get() + 1;
    let input = crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef,
        Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(1, rows))) as ArrayRef,
    ]);
    let (_, output) = execute(plan, Arc::clone(&schema), schema, vec![vec![input]])
        .expect("emit bounded aggregate result views");

    assert_eq!(output.iter().map(|batch| batch.num_rows()).sum::<usize>(), rows);
    assert_eq!(output.len(), 2);
    assert!(output.iter().all(|batch| batch.num_rows() <= AGGREGATE_BATCH_ROWS.get()));
}
