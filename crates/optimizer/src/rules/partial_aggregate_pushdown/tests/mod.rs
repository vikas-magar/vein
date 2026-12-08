use std::sync::Arc;

use parser::ast::expr::BinaryOp;
use parser::ast::pipe_op::JoinType;
use plan::{
    ColumnId, LogicalExpr, LogicalLiteral, LogicalPlan, PlanTraversal, ResolvedColumn,
    TableMetadata, VeinDataType, VeinSchema,
};

use crate::context::OptimizerContext;
use crate::rule::OptimizerRule;

use super::OwnerOuterCountPushdownRule;

fn field(id: usize, name: &str, nullable: bool) -> Arc<ResolvedColumn> {
    Arc::new(ResolvedColumn::new(ColumnId(id), name, None, VeinDataType::Int64)
        .with_nullable(nullable))
}

fn scan(name: &str, fields: Vec<Arc<ResolvedColumn>>) -> LogicalPlan {
    let schema = Arc::new(VeinSchema::new(fields.clone()));
    LogicalPlan::Scan {
        table: Arc::new(TableMetadata::new(name, schema)),
        projection: None,
        filters: Vec::new(),
        schema: Box::new(VeinSchema::new(fields)),
    }
}

fn plan(distinct: bool, mixed_residual: bool) -> LogicalPlan {
    let customer_key = field(1, "c_custkey", false);
    let customer_name = Arc::new(ResolvedColumn::new(
        ColumnId(2), "c_name", None, VeinDataType::Utf8,
    ));
    let orders_key = field(3, "o_custkey", false);
    let order_key = field(4, "o_orderkey", true);
    let comment = Arc::new(ResolvedColumn::new(
        ColumnId(5), "o_comment", None, VeinDataType::Utf8,
    ));
    let left = scan("customer", vec![customer_key.clone(), customer_name.clone()]);
    let right = scan("orders", vec![orders_key.clone(), order_key.clone(), comment.clone()]);
    let equality = LogicalExpr::BinaryOp {
        left: Box::new(LogicalExpr::Column(customer_key.clone())),
        op: BinaryOp::Eq,
        right: Box::new(LogicalExpr::Column(orders_key)),
        return_type: VeinDataType::Boolean,
    };
    let like = LogicalExpr::Like {
        expr: Box::new(LogicalExpr::Column(comment)),
        pattern: Box::new(LogicalExpr::Literal(LogicalLiteral::String("%special%".into()))),
        negated: true,
    };
    let mut on = LogicalExpr::BinaryOp {
        left: Box::new(equality), op: BinaryOp::And, right: Box::new(like),
        return_type: VeinDataType::Boolean,
    };
    if mixed_residual {
        on = LogicalExpr::BinaryOp {
            left: Box::new(on), op: BinaryOp::And,
            right: Box::new(LogicalExpr::BinaryOp {
                left: Box::new(LogicalExpr::Column(order_key.clone())), op: BinaryOp::Gt,
                right: Box::new(LogicalExpr::Column(customer_key.clone())),
                return_type: VeinDataType::Boolean,
            }), return_type: VeinDataType::Boolean,
        };
    }
    let mut joined_fields = left.schema().fields.clone();
    joined_fields.extend(right.schema().fields.iter().map(|column| {
        Arc::new(column.as_ref().clone().with_nullable(true))
    }));
    let joined = LogicalPlan::Join {
        join_type: JoinType::Left, left: Box::new(left), right: Box::new(right),
        on: Some(on), using: Vec::new(), schema: Box::new(VeinSchema::new(joined_fields)),
    };
    LogicalPlan::Aggregate {
        input: Box::new(joined),
        grouping_sets: vec![vec![
            LogicalExpr::Column(customer_key), LogicalExpr::Column(customer_name),
        ]],
        aggs: vec![LogicalExpr::FunctionCall {
            name: "count".into(), args: vec![LogicalExpr::Column(order_key)],
            is_aggregate: true, distinct, return_type: VeinDataType::Int64,
        }],
        schema: Box::new(VeinSchema::new(vec![
            field(6, "c_custkey", false),
            Arc::new(ResolvedColumn::new(ColumnId(7), "c_name", None, VeinDataType::Utf8)),
            field(8, "c_count", true),
        ])),
    }
}

#[test]
fn preaggregates_right_count_and_keeps_zero_count_case() {
    let original = plan(false, false);
    let original_schema = original.schema().clone();
    let rewritten = OwnerOuterCountPushdownRule.apply(&original, &OptimizerContext::default())
        .expect("rule analysis")
        .expect("eligible LEFT JOIN COUNT should rewrite");
    assert_eq!(rewritten.schema().fields, original_schema.fields);
    let LogicalPlan::Project { input, .. } = rewritten else { panic!("widened sum needs a cast projection") };
    let LogicalPlan::Aggregate { input, aggs, .. } = *input else { panic!("final count aggregate") };
    assert!(matches!(aggs.as_slice(), [LogicalExpr::FunctionCall { name, .. }] if name == "sum"));
    let LogicalPlan::Join { right, on: Some(_), .. } = *input else { panic!("preaggregated LEFT JOIN") };
    let LogicalPlan::Aggregate { input: partial_input, grouping_sets, aggs, .. } = *right
        else { panic!("right input must be grouped before joining") };
    assert!(matches!(grouping_sets[0].as_slice(), [LogicalExpr::Column(key)] if key.id == ColumnId(3)));
    assert!(matches!(aggs.as_slice(), [LogicalExpr::FunctionCall { name, args, distinct: false, .. }]
        if name == "count" && matches!(args.as_slice(), [LogicalExpr::Column(column)] if column.id == ColumnId(4))));
    assert!(matches!(*partial_input, LogicalPlan::Filter { .. }), "ON's right-only filter must run before partial grouping");
}

#[test]
fn does_not_rewrite_distinct_or_cross_side_residual_counts() {
    let context = OptimizerContext::default();
    assert!(OwnerOuterCountPushdownRule.apply(&plan(true, false), &context).unwrap().is_none());
    assert!(OwnerOuterCountPushdownRule.apply(&plan(false, true), &context).unwrap().is_none());
}
