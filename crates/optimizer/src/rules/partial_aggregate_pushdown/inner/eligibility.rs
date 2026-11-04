//! Semantic proofs and function capabilities for inner-join partial aggregation.

use std::collections::HashSet;

use functions::AggregateDecomposition;
use parser::ast::{expr::BinaryOp, pipe_op::JoinType};
use plan::{ColumnId, LogicalExpr, LogicalPlan, PlanTraversal, ResolvedColumnRef};

use crate::context::OptimizerContext;
use crate::rules::predicate_analysis::conjuncts;

#[derive(Clone, Copy)]
pub(super) enum Side { Left, Right }

impl Side {
    pub(super) fn is_left(self) -> bool { matches!(self, Self::Left) }
}

#[derive(Clone)]
pub(super) struct JoinKey {
    pub(super) left: ResolvedColumnRef,
    pub(super) right: ResolvedColumnRef,
}

impl JoinKey {
    pub(super) fn on(&self, side: Side) -> &ResolvedColumnRef {
        if side.is_left() { &self.left } else { &self.right }
    }
}

pub(super) struct AggregateCall {
    pub(super) arguments: Vec<LogicalExpr>,
    pub(super) decomposition: AggregateDecomposition,
}

pub(super) struct Candidate {
    pub(super) side: Side,
    pub(super) keys: Vec<JoinKey>,
    pub(super) aggregates: Vec<AggregateCall>,
}

pub(super) fn analyze(plan: &LogicalPlan, context: &OptimizerContext) -> Option<Candidate> {
    let LogicalPlan::Aggregate { input, grouping_sets, aggs, schema } = plan else { return None };
    let [groups] = grouping_sets.as_slice() else { return None };
    if groups.is_empty() || aggs.is_empty() || schema.fields.len() != groups.len() + aggs.len() { return None; }
    let LogicalPlan::Join { join_type: JoinType::Inner, left, right, on: Some(on), using, .. } = input.as_ref()
    else { return None };
    if !using.is_empty() { return None; }

    let left_ids = ids(left);
    let right_ids = ids(right);
    if !left_ids.is_disjoint(&right_ids) { return None; }
    let keys = join_keys(on, &left_ids, &right_ids)?;

    let mut calls = Vec::with_capacity(aggs.len());
    let mut aggregate_side: Option<Side> = None;
    let mut all_argument_ids = HashSet::new();
    for aggregate in aggs {
        let LogicalExpr::FunctionCall { name, args, is_aggregate: true, distinct: false, return_type } = aggregate
        else { return None };
        if args.is_empty() && !name.eq_ignore_ascii_case("count") { return None; }
        let mut argument_ids = HashSet::new();
        for argument in args {
            if !safe(argument) || has_aggregate(argument) { return None; }
            argument_ids.extend(references(argument)?);
        }
        let side = if argument_ids.is_empty() {
            aggregate_side.unwrap_or(Side::Left)
        } else if argument_ids.is_subset(&left_ids) {
            Side::Left
        } else if argument_ids.is_subset(&right_ids) {
            Side::Right
        } else {
            return None;
        };
        if aggregate_side.is_some_and(|current| current.is_left() != side.is_left()) { return None; }
        aggregate_side = Some(side);
        all_argument_ids.extend(argument_ids);
        let argument_types = args.iter().map(LogicalExpr::data_type).collect::<Vec<_>>();
        let decomposition = context.aggregate_decomposition(name, &argument_types, return_type)?;
        calls.push(AggregateCall { arguments: args.clone(), decomposition });
    }

    let side = aggregate_side?;
    let (source_ids, other_ids) = if side.is_left() { (&left_ids, &right_ids) } else { (&right_ids, &left_ids) };
    if !all_argument_ids.is_subset(source_ids) { return None; }
    for group in groups {
        let LogicalExpr::Column(column) = group else { return None };
        if !source_ids.contains(&column.id) && !other_ids.contains(&column.id) { return None; }
    }
    Some(Candidate { side, keys, aggregates: calls })
}

pub(super) fn one_sided_grouping_is_reductive(plan: &LogicalPlan, candidate: &Candidate) -> bool {
    let LogicalPlan::Aggregate { input, grouping_sets, .. } = plan else { return false };
    let LogicalPlan::Join { left, right, .. } = input.as_ref() else { return false };
    let [groups] = grouping_sets.as_slice() else { return false };
    let (source, other) = if candidate.side.is_left() { (left, right) } else { (right, left) };
    let source_ids = ids(source);
    let other_ids = ids(other);
    let dimension_groups = groups.iter().filter(|group| matches!(group,
        LogicalExpr::Column(column) if other_ids.contains(&column.id))).count();
    let mut lower_ids = groups.iter().filter_map(|group| match group {
        LogicalExpr::Column(column) if source_ids.contains(&column.id) => Some(column.id),
        _ => None,
    }).collect::<HashSet<_>>();
    lower_ids.extend(candidate.keys.iter().map(|key| key.on(candidate.side).id));
    let join_key_count = candidate.keys.iter().map(|key| key.on(candidate.side).id)
        .collect::<HashSet<_>>().len();
    dimension_groups > 0 && lower_ids.len() < groups.len() && lower_ids.len() <= join_key_count + 1
}

fn join_keys(expression: &LogicalExpr, left: &HashSet<ColumnId>, right: &HashSet<ColumnId>) -> Option<Vec<JoinKey>> {
    let mut keys = Vec::new();
    for term in conjuncts(expression) {
        let LogicalExpr::BinaryOp { left: lhs, op: BinaryOp::Eq, right: rhs, .. } = term else { return None };
        let (LogicalExpr::Column(a), LogicalExpr::Column(b)) = (lhs.as_ref(), rhs.as_ref()) else { return None };
        let pair = if left.contains(&a.id) && right.contains(&b.id) { (a.clone(), b.clone()) } else if right.contains(&a.id) && left.contains(&b.id) { (b.clone(), a.clone()) } else { return None };
        keys.push(JoinKey { left: pair.0, right: pair.1 });
    }
    (!keys.is_empty()).then_some(keys)
}

fn ids(plan: &LogicalPlan) -> HashSet<ColumnId> {
    plan.schema().fields.iter().map(|field| field.id).collect()
}

fn references(expression: &LogicalExpr) -> Option<HashSet<ColumnId>> {
    match expression {
        LogicalExpr::Column(column) => Some(HashSet::from([column.id])),
        LogicalExpr::OuterColumn(_) | LogicalExpr::ScalarSubquery(_) | LogicalExpr::Exists { .. } => None,
        _ => expression.children().into_iter().try_fold(HashSet::new(), |mut ids, child| {
            ids.extend(references(child)?);
            Some(ids)
        }),
    }
}

fn safe(expression: &LogicalExpr) -> bool {
    super::projection::safe_scalar(expression)
        && !expression.is_volatile()
        && expression.subquery_plans().is_empty()
}

fn has_aggregate(expression: &LogicalExpr) -> bool {
    matches!(expression, LogicalExpr::FunctionCall { is_aggregate: true, .. })
        || expression.children().into_iter().any(has_aggregate)
}
