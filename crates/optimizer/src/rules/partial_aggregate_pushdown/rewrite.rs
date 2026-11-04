//! Build the lower grouped count and restore the original aggregate contract.

use std::sync::Arc;

use parser::ast::expr::BinaryOp;
use plan::{ColumnId, LogicalExpr, LogicalLiteral, LogicalPlan, PlanTraversal, ResolvedColumn, VeinSchema};
use types::VeinDataType;

use super::eligibility::Candidate;
use crate::rules::predicate_analysis::conjunction;

pub(super) fn apply(plan: &LogicalPlan, candidate: Candidate) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate { input, grouping_sets, schema, .. } = plan else { return None };
    let LogicalPlan::Join { left, right, .. } = input.as_ref() else { return None };
    let mut next = max_column_id(plan)?.checked_add(1)?;
    let partial_key = candidate.right_key.derived(
        take_id(&mut next)?, candidate.right_key.name.clone(), None,
    );
    let partial_count = Arc::new(ResolvedColumn::new(
        take_id(&mut next)?, "__partial_count", None, candidate.count_type.clone(),
    ).with_nullable(true));
    let sum_column = Arc::new(ResolvedColumn::new(
        take_id(&mut next)?, "__partial_count_sum", None,
        candidate.count_type.sum_result_type()?,
    ).with_nullable(true));

    let filtered_right = match conjunction(candidate.right_filters) {
        Some(predicate) => LogicalPlan::Filter { input: right.clone(), predicate },
        None => (**right).clone(),
    };
    let lower = LogicalPlan::Aggregate {
        input: Box::new(filtered_right),
        grouping_sets: vec![vec![LogicalExpr::Column(Arc::clone(&candidate.right_key))]],
        aggs: vec![LogicalExpr::FunctionCall {
            name: "count".into(),
            args: candidate.count_args,
            is_aggregate: true,
            distinct: false,
            return_type: candidate.count_type.clone(),
        }],
        schema: Box::new(VeinSchema::new(vec![Arc::clone(&partial_key), Arc::clone(&partial_count)])),
    };

    let mut join_fields = left.schema().fields.clone();
    join_fields.extend(lower.schema().fields.iter().map(null_extended));
    let join_on = std::iter::once(LogicalExpr::BinaryOp {
        left: Box::new(LogicalExpr::Column(candidate.left_key)),
        op: BinaryOp::Eq,
        right: Box::new(LogicalExpr::Column(Arc::clone(&partial_key))),
        return_type: VeinDataType::Boolean,
    }).chain(candidate.retained_on);
    let joined = LogicalPlan::Join {
        join_type: parser::ast::pipe_op::JoinType::Left,
        left: left.clone(),
        right: Box::new(lower),
        on: conjunction(join_on),
        using: Vec::new(),
        schema: Box::new(VeinSchema::new(join_fields)),
    };

    let count_on_join = LogicalExpr::Column(Arc::clone(&partial_count));
    let count_or_zero = LogicalExpr::Case {
        when: vec![LogicalExpr::IsNull { expr: Box::new(count_on_join.clone()) }],
        then: vec![LogicalExpr::Literal(LogicalLiteral::Int64(0))],
        else_: Some(Box::new(count_on_join)),
        return_type: candidate.count_type.clone(),
    };
    let sum_type = sum_column.data_type.clone();
    let upper = LogicalPlan::Aggregate {
        input: Box::new(joined),
        grouping_sets: grouping_sets.clone(),
        aggs: vec![LogicalExpr::FunctionCall {
            name: "sum".into(),
            args: vec![count_or_zero],
            is_aggregate: true,
            distinct: false,
            return_type: sum_type,
        }],
        schema: Box::new(VeinSchema::new(
            schema.fields[..schema.fields.len() - 1].iter().cloned()
                .chain(std::iter::once(Arc::clone(&sum_column))).collect(),
        )),
    };
    let mut projection = schema.fields[..schema.fields.len() - 1].iter().cloned()
        .map(LogicalExpr::Column).collect::<Vec<_>>();
    projection.push(LogicalExpr::Cast {
        expr: Box::new(LogicalExpr::Column(sum_column)),
        target_type: candidate.count_type,
    });
    Some(LogicalPlan::Project { input: Box::new(upper), exprs: projection, schema: schema.clone() })
}

fn null_extended(column: &plan::ResolvedColumnRef) -> plan::ResolvedColumnRef {
    if column.nullable { Arc::clone(column) } else { Arc::new(column.as_ref().clone().with_nullable(true)) }
}

pub(crate) fn take_id(next: &mut usize) -> Option<ColumnId> {
    let id = ColumnId(*next);
    *next = (*next).checked_add(1)?;
    Some(id)
}

pub(crate) fn max_column_id(plan: &LogicalPlan) -> Option<usize> {
    let mut max = plan.schema().fields.iter().map(|field| field.id.0).max();
    plan.for_each_expression(&mut |_, expr| max_expression_id(expr, &mut max));
    for child in plan.children() { max = max.max(max_column_id(child)); }
    for subquery in plan.subquery_plans() { max = max.max(max_column_id(subquery)); }
    max
}

fn max_expression_id(expr: &LogicalExpr, max: &mut Option<usize>) {
    match expr {
        LogicalExpr::Column(column) | LogicalExpr::OuterColumn(column) => {
            *max = Some(max.map_or(column.id.0, |current| current.max(column.id.0)));
        }
        _ => {}
    }
    for child in expr.children() { max_expression_id(child, max); }
}
