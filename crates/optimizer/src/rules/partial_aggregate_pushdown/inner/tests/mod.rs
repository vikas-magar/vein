use std::sync::Arc;

use functions::FunctionRegistry;
use parser::ast::{expr::BinaryOp, pipe_op::JoinType};
use plan::{
    ColumnId, ColumnStatistics, LogicalExpr, LogicalLiteral, LogicalPlan, PlanTraversal, ResolvedColumn,
    TableMetadata, TableStatistics, VeinDataType, VeinSchema,
};

use super::super::InnerAggregatePushdownRule;
use crate::context::OptimizerContext;
use crate::rule::OptimizerRule;

fn column(id: usize, name: &str, data_type: VeinDataType) -> Arc<ResolvedColumn> {
    Arc::new(ResolvedColumn::new(ColumnId(id), name, None, data_type))
}

fn scan(name: &str, fields: Vec<Arc<ResolvedColumn>>, fact_key_distinct: u64) -> LogicalPlan {
    let schema = Arc::new(VeinSchema::new(fields.clone()));
    let rows = if name == "fact" { 1_000_000 } else { 10_000 };
    let column_statistics = fields.iter().map(|field| {
        let distinct = match field.name.as_str() {
            "fact_key" => fact_key_distinct,
            "dim_key" => 10_000,
            _ => rows,
        };
        (field.name.clone(), ColumnStatistics {
            distinct_count: Some(distinct),
            null_count: Some(0),
            ..ColumnStatistics::default()
        })
    }).collect();
    let statistics = TableStatistics { num_rows: Some(rows), column_statistics, ..TableStatistics::default() };
    LogicalPlan::Scan {
        table: Arc::new(TableMetadata::new(name, schema).with_statistics(statistics)),
        projection: None,
        filters: Vec::new(),
        schema: Box::new(VeinSchema::new(fields)),
    }
}

fn plan(measure_type: VeinDataType, join_type: JoinType, residual: bool, fact_key_distinct: u64) -> LogicalPlan {
    let fact_key = column(1, "fact_key", VeinDataType::Int64);
    let measure = column(2, "amount", measure_type.clone());
    let dim_key = column(3, "dim_key", VeinDataType::Int64);
    let name = column(4, "name", VeinDataType::Utf8);
    let region = column(5, "region", VeinDataType::Utf8);
    let left = scan("fact", vec![fact_key.clone(), measure.clone()], fact_key_distinct);
    let right = scan("dimension", vec![dim_key.clone(), name.clone(), region.clone()], fact_key_distinct);
    let equality = LogicalExpr::BinaryOp {
        left: Box::new(LogicalExpr::Column(fact_key.clone())),
        op: BinaryOp::Eq,
        right: Box::new(LogicalExpr::Column(dim_key.clone())),
        return_type: VeinDataType::Boolean,
    };
    let on = if residual {
        LogicalExpr::BinaryOp {
            left: Box::new(equality),
            op: BinaryOp::And,
            right: Box::new(LogicalExpr::BinaryOp {
                left: Box::new(LogicalExpr::Column(measure.clone())),
                op: BinaryOp::Gt,
                right: Box::new(LogicalExpr::Column(dim_key.clone())),
                return_type: VeinDataType::Boolean,
            }),
            return_type: VeinDataType::Boolean,
        }
    } else { equality };
    let mut fields = left.schema().fields.clone();
    fields.extend(right.schema().fields.iter().cloned());
    let joined = LogicalPlan::Join {
        join_type,
        left: Box::new(left),
        right: Box::new(right),
        on: Some(on),
        using: Vec::new(),
        schema: Box::new(VeinSchema::new(fields)),
    };
    let result_type = if matches!(measure_type, VeinDataType::Decimal128(_, _)) {
        VeinDataType::Decimal128(38, 2)
    } else { VeinDataType::Float64 };
    LogicalPlan::Aggregate {
        input: Box::new(joined),
        grouping_sets: vec![vec![LogicalExpr::Column(name), LogicalExpr::Column(region)]],
        aggs: vec![LogicalExpr::FunctionCall {
            name: "sum".into(),
            args: vec![LogicalExpr::Column(measure)],
            is_aggregate: true,
            distinct: false,
            return_type: result_type.clone(),
        }],
        schema: Box::new(VeinSchema::new(vec![
            column(6, "name", VeinDataType::Utf8), column(7, "region", VeinDataType::Utf8),
            column(8, "revenue", result_type),
        ])),
    }
}

fn projected_measure_plan() -> LogicalPlan {
    let LogicalPlan::Aggregate { input, grouping_sets, mut aggs, schema } =
        plan(VeinDataType::Decimal128(15, 2), JoinType::Inner, false, 10_000)
    else { unreachable!() };
    let LogicalPlan::Join { schema: join_schema, .. } = input.as_ref() else { unreachable!() };
    let LogicalExpr::FunctionCall { args, .. } = &aggs[0] else { unreachable!() };
    let LogicalExpr::Column(measure) = &args[0] else { unreachable!() };
    let computed = column(20, "computed_amount", measure.data_type.clone());
    let mut exprs = join_schema.fields.iter().cloned().map(LogicalExpr::Column).collect::<Vec<_>>();
    exprs.push(LogicalExpr::BinaryOp {
        left: Box::new(LogicalExpr::Column(measure.clone())),
        op: BinaryOp::Plus,
        right: Box::new(LogicalExpr::Literal(LogicalLiteral::Decimal(0, 15, 2))),
        return_type: measure.data_type.clone(),
    });
    let mut fields = join_schema.fields.clone();
    fields.push(computed.clone());
    let projected = LogicalPlan::Project {
        input,
        exprs,
        schema: Box::new(VeinSchema::new(fields)),
    };
    let LogicalExpr::FunctionCall { args, .. } = &mut aggs[0] else { unreachable!() };
    args[0] = LogicalExpr::Column(computed);
    LogicalPlan::Aggregate { input: Box::new(projected), grouping_sets, aggs, schema }
}

fn context() -> OptimizerContext {
    OptimizerContext::default()
        .with_aggregate_decomposition_provider(Arc::new(FunctionRegistry::with_builtins()))
}

#[test]
fn decimal_sum_is_preaggregated_when_join_retention_is_high() {
    let original = plan(VeinDataType::Decimal128(15, 2), JoinType::Inner, false, 10_000);
    let context = context();
    let LogicalPlan::Aggregate { input, .. } = &original else { panic!("aggregate") };
    let join_rows = context.estimate_plan(input).last().unwrap().rows.value().unwrap();
    assert!(join_rows >= 0.7 * 1_000_000.0, "fixture must satisfy the retention guard");
    let rewritten = InnerAggregatePushdownRule.apply(&original, &context).unwrap()
        .expect("safe Decimal128 SUM should decompose");
    assert_eq!(rewritten.schema().fields, original.schema().fields);
    let LogicalPlan::Project { input, .. } = rewritten else { panic!("final narrowing projection") };
    let LogicalPlan::Aggregate { input, aggs: upper_aggs, .. } = *input else { panic!("combine aggregate") };
    let LogicalPlan::Join { left, .. } = *input else { panic!("inner join") };
    let LogicalPlan::Aggregate { grouping_sets, aggs: lower_aggs, .. } = *left else { panic!("partial aggregate") };
    assert!(matches!(grouping_sets[0].as_slice(), [LogicalExpr::Column(key)] if key.id == ColumnId(1)));
    assert!(matches!(lower_aggs.as_slice(), [LogicalExpr::FunctionCall { return_type: VeinDataType::Decimal256(76, 2), .. }]));
    assert!(matches!(upper_aggs.as_slice(), [LogicalExpr::FunctionCall { return_type: VeinDataType::Decimal256(76, 2), .. }]));
}

#[test]
fn unsupported_types_residual_predicates_and_outer_joins_are_not_rewritten() {
    let rule = InnerAggregatePushdownRule;
    let context = context();
    assert!(rule.apply(&plan(VeinDataType::Float64, JoinType::Inner, false, 10_000), &context).unwrap().is_none());
    assert!(rule.apply(&plan(VeinDataType::Decimal128(15, 2), JoinType::Inner, true, 10_000), &context).unwrap().is_none());
    assert!(rule.apply(&plan(VeinDataType::Decimal128(15, 2), JoinType::Left, false, 10_000), &context).unwrap().is_none());
}

#[test]
fn selective_join_cost_gate_avoids_fact_side_partial_aggregation() {
    let original = plan(VeinDataType::Decimal128(15, 2), JoinType::Inner, false, 500_000);
    let context = context();
    let LogicalPlan::Aggregate { input, .. } = &original else { panic!("aggregate") };
    let join_rows = context.estimate_plan(input).last().unwrap().rows.value().unwrap();
    assert!(join_rows < 0.7 * 1_000_000.0);
    assert!(InnerAggregatePushdownRule.apply(&original, &context).unwrap().is_none());
}

#[test]
fn computed_measure_project_is_inlined_before_partial_aggregation() {
    let original = projected_measure_plan();
    let rewritten = InnerAggregatePushdownRule.apply(&original, &context()).unwrap()
        .expect("safe projected measure should be inlined");
    let LogicalPlan::Project { input, .. } = rewritten else { panic!("final projection") };
    let LogicalPlan::Aggregate { input, .. } = *input else { panic!("combine aggregate") };
    let LogicalPlan::Join { left, .. } = *input else { panic!("join under aggregate") };
    let LogicalPlan::Aggregate { aggs, .. } = *left else { panic!("fact-side partial aggregate") };
    assert!(matches!(&aggs[0], LogicalExpr::FunctionCall { args, .. }
        if matches!(args.first(), Some(LogicalExpr::BinaryOp { .. }))));
}
