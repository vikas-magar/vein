//! Proof conditions for LEFT JOIN partial-count aggregation.

use std::collections::HashSet;

use parser::ast::expr::BinaryOp;
use parser::ast::pipe_op::JoinType;
use plan::{ColumnId, LogicalExpr, LogicalPlan, PlanTraversal, ResolvedColumnRef, VeinDataType};

use crate::rules::predicate_analysis::conjuncts;

pub(super) struct Candidate {
    pub(super) left_key: ResolvedColumnRef,
    pub(super) right_key: ResolvedColumnRef,
    pub(super) count_args: Vec<LogicalExpr>,
    pub(super) count_type: VeinDataType,
    pub(super) right_filters: Vec<LogicalExpr>,
    pub(super) retained_on: Vec<LogicalExpr>,
}

pub(super) fn analyze(plan: &LogicalPlan) -> Option<Candidate> {
    let LogicalPlan::Aggregate { input, grouping_sets, aggs, schema } = plan else {
        return None;
    };
    let [groups] = grouping_sets.as_slice() else { return None };
    let [LogicalExpr::FunctionCall {
        name, args, is_aggregate: true, distinct: false, return_type,
    }] = aggs.as_slice() else { return None };
    if !name.eq_ignore_ascii_case("count") || return_type != &VeinDataType::Int64
        || args.len() > 1 || schema.fields.len() != groups.len() + 1 || groups.is_empty()
    {
        return None;
    }

    let LogicalPlan::Join { join_type: JoinType::Left, left, right, on: Some(on), using, .. } = input.as_ref()
    else { return None };
    if !using.is_empty() || !safe(on) { return None; }

    let left_ids = column_ids(left);
    let right_ids = column_ids(right);
    if !left_ids.is_disjoint(&right_ids) { return None; }
    let mut group_ids = HashSet::new();
    for group in groups {
        let LogicalExpr::Column(column) = group else { return None };
        if !left_ids.contains(&column.id) || !group_ids.insert(column.id) { return None; }
    }
    if args.first().is_some_and(|arg| {
        !safe(arg) || has_aggregate(arg) || referenced_ids(arg)
            .is_none_or(|ids| !ids.iter().all(|id| right_ids.contains(id)))
    }) {
        return None;
    }

    let mut keys = None;
    let mut right_filters = Vec::new();
    let mut retained_on = Vec::new();
    for term in conjuncts(on) {
        if let Some((left_key, right_key)) = cross_key(term, &left_ids, &right_ids) {
            if keys.replace((left_key, right_key)).is_some() { return None; }
            continue;
        }
        let ids = referenced_ids(term)?;
        if !ids.is_empty() && ids.iter().all(|id| right_ids.contains(id)) {
            right_filters.push(term.clone());
        } else if ids.iter().all(|id| left_ids.contains(id)) {
            retained_on.push(term.clone());
        } else {
            return None;
        }
    }
    let (left_key, right_key) = keys?;
    Some(Candidate {
        left_key, right_key, count_args: args.clone(),
        count_type: return_type.clone(), right_filters, retained_on,
    })
}

fn cross_key(
    expr: &LogicalExpr,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
) -> Option<(ResolvedColumnRef, ResolvedColumnRef)> {
    let LogicalExpr::BinaryOp { left, op: BinaryOp::Eq, right, .. } = expr else { return None };
    let (LogicalExpr::Column(a), LogicalExpr::Column(b)) = (left.as_ref(), right.as_ref())
    else { return None };
    if left_ids.contains(&a.id) && right_ids.contains(&b.id) {
        Some((a.clone(), b.clone()))
    } else if right_ids.contains(&a.id) && left_ids.contains(&b.id) {
        Some((b.clone(), a.clone()))
    } else { None }
}

fn safe(expr: &LogicalExpr) -> bool {
    expr.is_reorder_safe() && !expr.is_volatile() && expr.subquery_plans().is_empty()
}

fn referenced_ids(expr: &LogicalExpr) -> Option<Vec<ColumnId>> {
    match expr {
        LogicalExpr::OuterColumn(_) | LogicalExpr::ScalarSubquery(_) | LogicalExpr::Exists { .. } => None,
        LogicalExpr::Column(column) => Some(vec![column.id]),
        _ => expr.children().into_iter().try_fold(Vec::new(), |mut ids, child| {
            ids.extend(referenced_ids(child)?);
            Some(ids)
        }),
    }
}

fn column_ids(plan: &LogicalPlan) -> HashSet<ColumnId> {
    plan.schema().fields.iter().map(|field| field.id).collect()
}

fn has_aggregate(expr: &LogicalExpr) -> bool {
    matches!(expr, LogicalExpr::FunctionCall { is_aggregate: true, .. })
        || expr.children().into_iter().any(has_aggregate)
}
