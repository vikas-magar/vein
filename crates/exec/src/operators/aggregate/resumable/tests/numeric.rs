use super::support::execute;
use super::*;
use arrow::array::{ArrayRef, Decimal256Array};
use arrow::datatypes::{DataType, Field, Schema, i256};

#[test]
fn decimal256_sum_preserves_wide_values_across_worker_combination() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Decimal256(76, 0),
        false,
    )]));
    let plan = AggregatePlan {
        groups: 0,
        estimated_groups: None,
        grouping_sets: None,
        emit_empty_group_on_empty_input: true,
        aggs: vec![AggOpCode::Sum],
        aggregate_input_types: vec![VeinDataType::Decimal256(76, 0)],
        types: vec![VeinDataType::Decimal256(76, 0)],
    };
    let wide = i256::from(10_i8).checked_pow(40).expect("wide test value");
    let batch = |value| {
        let array = Decimal256Array::from(vec![value])
            .with_precision_and_scale(76, 0)
            .expect("valid Decimal256 input");
        crate::pipeline::test_support::dense_view(vec![Arc::new(array) as ArrayRef])
    };

    let (_, output) = execute(
        plan,
        Arc::clone(&schema),
        schema,
        vec![vec![batch(wide)], vec![batch(i256::ONE)]],
    )
        .expect("combine wide decimal worker states");

    let sum = crate::pipeline::test_support::materialized_column::<Decimal256Array>(&output[0], 0);
    assert_eq!(sum.value(0), wide.checked_add(i256::ONE).expect("expected wide sum"));
    assert_eq!(sum.precision(), 76);
    assert_eq!(sum.scale(), 0);
}
