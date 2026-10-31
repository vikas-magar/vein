use super::support::execute;
use super::*;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use common::protocol::pipeline_graph::PipelinePhase;
use std::collections::BTreeMap;

#[test]
fn local_workers_combine_grouped_state_before_single_source_finalization() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("value", DataType::Int64, true),
    ]));
    let plan = AggregatePlan {
        groups: 1,
        estimated_groups: None,
        grouping_sets: None,
        emit_empty_group_on_empty_input: true,
        aggs: vec![AggOpCode::Count],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Int64, VeinDataType::Int64],
    };
    let batch = |keys: Vec<Option<i64>>, values: Vec<Option<i64>>| {
        crate::pipeline::test_support::dense_view(vec![
            Arc::new(Int64Array::from(keys)) as ArrayRef,
            Arc::new(Int64Array::from(values)) as ArrayRef,
        ])
    };
    let (state, output) = execute(
        plan,
        Arc::clone(&schema),
        schema,
        vec![
            vec![batch(vec![Some(1), None], vec![Some(8), Some(9)])],
            vec![batch(vec![Some(1), Some(2), None], vec![Some(7), Some(6), None])],
        ],
    )
        .expect("run and combine resumable aggregate workers");

    let mut actual = BTreeMap::new();
    for batch in output {
        let keys = crate::pipeline::test_support::materialized_column::<Int64Array>(&batch, 0);
        let counts = crate::pipeline::test_support::materialized_column::<Int64Array>(&batch, 1);
        for row in 0..batch.num_rows() {
            actual.insert(keys.is_valid(row).then(|| keys.value(row)), counts.value(row));
        }
    }
    assert_eq!(actual.len(), 3, "equal keys from workers form one output group");
    assert_eq!(actual, BTreeMap::from([(None, 1), (Some(1), 2), (Some(2), 1)]));
    assert!(state.create_stage(PipelinePhase::Source).is_err(), "source finalization is one-shot");
}

#[test]
fn empty_global_count_finalizes_to_zero_without_input_batches() {
    let schema = Arc::new(Schema::new(vec![Field::new("count", DataType::Int64, false)]));
    let plan = AggregatePlan {
        groups: 0,
        estimated_groups: None,
        grouping_sets: None,
        emit_empty_group_on_empty_input: true,
        aggs: vec![AggOpCode::Count],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Int64],
    };
    let (_, output) = execute(plan, Arc::clone(&schema), schema, Vec::new())
        .expect("finalize an empty scalar aggregate");
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].num_rows(), 1);
    let count = crate::pipeline::test_support::materialized_column::<Int64Array>(&output[0], 0);
    assert_eq!(count.value(0), 0);
}
