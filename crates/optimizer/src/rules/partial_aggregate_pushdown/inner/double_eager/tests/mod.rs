use std::collections::HashMap;
use std::sync::Arc;

use catalog::{ColumnStatistics, TableStatistics};
use functions::FunctionRegistry;
use parser::ast::{expr::BinaryOp, pipe_op::JoinType};
use plan::{
    ColumnId, LogicalExpr, LogicalPlan, PlanTraversal, ResolvedColumn, TableMetadata,
    VeinDataType, VeinSchema,
};

use super::super::eligibility;
use crate::context::OptimizerContext;

fn column(id: usize, name: &str, data_type: VeinDataType) -> Arc<ResolvedColumn> {
    Arc::new(ResolvedColumn::new(ColumnId(id), name, None, data_type))
}

fn scan(name: &str, fields: Vec<Arc<ResolvedColumn>>, rows: Option<u64>, ndv: Option<u64>, key: &str) -> LogicalPlan {
    let schema = VeinSchema::new(fields.clone());
    let statistics = TableStatistics {
        num_rows: rows,
        column_statistics: HashMap::from([(key.into(), ColumnStatistics {
            distinct_count: ndv,
            null_count: Some(0),
            ..ColumnStatistics::default()
        })]),
        ..TableStatistics::default()
    };
    LogicalPlan::Scan {
        table: Arc::new(TableMetadata::new(name, Arc::new(schema.clone())).with_statistics(statistics)),
        projection: None,
        filters: Vec::new(),
        schema: Box::new(schema),
    }
}

fn fixture(rows: Option<u64>, ndv: Option<u64>) -> LogicalPlan {
    let fact_key = column(1, "fact_key", VeinDataType::Int64);
    let amount = column(2, "amount", VeinDataType::Decimal128(15, 2));
    let dim_key = column(3, "dim_key", VeinDataType::Int64);
    let dim_name = column(4, "dim_name", VeinDataType::Utf8);
    let left = scan("fact", vec![fact_key.clone(), amount.clone()], rows, ndv, "fact_key");
    let right = scan("dimension", vec![dim_key.clone(), dim_name.clone()], rows, ndv, "dim_key");
    let on = LogicalExpr::BinaryOp {
        left: Box::new(LogicalExpr::Column(fact_key.clone())),
        op: BinaryOp::Eq,
        right: Box::new(LogicalExpr::Column(dim_key)),
        return_type: VeinDataType::Boolean,
    };
    let fields = left.schema().fields.iter().chain(&right.schema().fields).cloned().collect();
    let joined = LogicalPlan::Join {
        join_type: JoinType::Inner,
        left: Box::new(left),
        right: Box::new(right),
        on: Some(on),
        using: Vec::new(),
        schema: Box::new(VeinSchema::new(fields)),
    };
    LogicalPlan::Aggregate {
        input: Box::new(joined),
        grouping_sets: vec![vec![LogicalExpr::Column(fact_key), LogicalExpr::Column(dim_name)]],
        aggs: vec![LogicalExpr::FunctionCall {
            name: "sum".into(),
            args: vec![LogicalExpr::Column(amount)],
            is_aggregate: true,
            distinct: false,
            return_type: VeinDataType::Decimal128(38, 2),
        }],
        schema: Box::new(VeinSchema::new(vec![
            column(10, "fact_key", VeinDataType::Int64),
            column(11, "dim_name", VeinDataType::Utf8),
            column(12, "total", VeinDataType::Decimal128(38, 2)),
        ])),
    }
}

fn context() -> OptimizerContext {
    OptimizerContext::default()
        .with_aggregate_decomposition_provider(Arc::new(FunctionRegistry::with_builtins()))
}

#[test]
fn double_eager_groups_both_inputs_and_weights_partial_sum_by_opposite_count() {
    let original = fixture(Some(10_000), Some(100));
    let context = context();
    let candidate = eligibility::analyze(&original, &context).expect("eligible SUM");
    let rewritten = super::apply(&original, &candidate, &context).expect("statistics justify rewrite");

    let LogicalPlan::Project { input, .. } = rewritten else { panic!("preserve final schema") };
    let LogicalPlan::Aggregate { input, aggs, .. } = *input else { panic!("final combine") };
    assert!(matches!(&aggs[0], LogicalExpr::FunctionCall { args, .. }
        if matches!(args.as_slice(), [LogicalExpr::BinaryOp { op: BinaryOp::Multiply, .. }])));
    let LogicalPlan::Join { left, right, .. } = *input else { panic!("join partial groups") };
    let LogicalPlan::Aggregate { grouping_sets, aggs, .. } = *left else { panic!("fact partial") };
    assert_eq!(grouping_sets[0].len(), 1);
    assert_eq!(aggs.len(), 2, "fact side carries row count and SUM state");
    let LogicalPlan::Aggregate { grouping_sets, aggs, .. } = *right else { panic!("dimension partial") };
    assert_eq!(grouping_sets[0].len(), 2, "dimension keeps join key and output group");
    assert_eq!(aggs.len(), 1, "dimension carries its row count");
}

#[test]
fn double_eager_requires_supported_join_and_collapse_estimates() {
    let context = context();
    for original in [fixture(None, Some(100)), fixture(Some(10_000), None), fixture(Some(100), Some(100))] {
        let candidate = eligibility::analyze(&original, &context).expect("semantic eligibility");
        assert!(super::apply(&original, &candidate, &context).is_none());
    }
}
