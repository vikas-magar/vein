//! Rebuilds an inner equijoin with lower mergeable aggregate states.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parser::ast::pipe_op::JoinType;
use plan::{ColumnId, LogicalExpr, LogicalPlan, PlanTraversal, ResolvedColumn, ResolvedColumnRef, VeinSchema};

use super::eligibility::Candidate;
use crate::rules::partial_aggregate_pushdown::rewrite::{max_column_id, take_id};

pub(super) fn apply(plan: &LogicalPlan, candidate: &Candidate) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate { input, grouping_sets, schema, .. } = plan else { return None };
    let [groups] = grouping_sets.as_slice() else { return None };
    let LogicalPlan::Join { left, right, on: Some(on), .. } = input.as_ref() else { return None };
    let target = if candidate.side.is_left() { left.as_ref() } else { right.as_ref() };
    let target_ids = target.schema().fields.iter().map(|field| field.id).collect::<HashSet<_>>();
    let mut next = max_column_id(plan)?.checked_add(1)?;
    let mut replacements = HashMap::new();
    let mut lower_groups = Vec::new();
    let mut lower_fields = Vec::new();
    let mut grouped_ids = HashSet::new();

    for group in groups {
        let LogicalExpr::Column(column) = group else { return None };
        if target_ids.contains(&column.id) {
            add_group(column, &mut next, &mut replacements, &mut grouped_ids,
                      &mut lower_groups, &mut lower_fields)?;
        }
    }
    for key in &candidate.keys {
        let column = key.on(candidate.side);
        add_group(column, &mut next, &mut replacements, &mut grouped_ids,
                  &mut lower_groups, &mut lower_fields)?;
    }

    let mut partial_columns = Vec::with_capacity(candidate.aggregates.len());
    let mut lower_aggregates = Vec::with_capacity(candidate.aggregates.len());
    for (index, call) in candidate.aggregates.iter().enumerate() {
        let decomposition = &call.decomposition;
        let output = Arc::new(ResolvedColumn::new(
            take_id(&mut next)?, format!("__partial_sum_{index}"), None,
            decomposition.partial_result_type.clone(),
        ).with_nullable(true));
        lower_aggregates.push(LogicalExpr::FunctionCall {
            name: decomposition.partial_function.clone(),
            args: call.arguments.clone(),
            is_aggregate: true,
            distinct: false,
            return_type: decomposition.partial_result_type.clone(),
        });
        partial_columns.push(output.clone());
        lower_fields.push(output);
    }
    let lower = LogicalPlan::Aggregate {
        input: Box::new(target.clone()),
        grouping_sets: vec![lower_groups],
        aggs: lower_aggregates,
        schema: Box::new(VeinSchema::new(lower_fields)),
    };
    let new_left = if candidate.side.is_left() { Box::new(lower.clone()) } else { left.clone() };
    let new_right = if candidate.side.is_left() { right.clone() } else { Box::new(lower) };
    let remapped_on = remap(on.clone(), &replacements).ok()?;
    let mut join_fields = new_left.schema().fields.clone();
    join_fields.extend(new_right.schema().fields.iter().cloned());
    let joined = LogicalPlan::Join {
        join_type: JoinType::Inner,
        left: new_left,
        right: new_right,
        on: Some(remapped_on),
        using: Vec::new(),
        schema: Box::new(VeinSchema::new(join_fields)),
    };

    let upper_groups = groups.iter().cloned()
        .map(|group| remap(group, &replacements).ok()).collect::<Option<Vec<_>>>()?;
    let mut upper_aggs = Vec::with_capacity(candidate.aggregates.len());
    let mut upper_outputs = Vec::with_capacity(candidate.aggregates.len());
    for (index, (call, partial)) in candidate.aggregates.iter().zip(&partial_columns).enumerate() {
        let decomposition = &call.decomposition;
        upper_aggs.push(LogicalExpr::FunctionCall {
            name: decomposition.combine_function.clone(),
            args: vec![LogicalExpr::Column(Arc::clone(partial))],
            is_aggregate: true,
            distinct: false,
            return_type: decomposition.combine_result_type.clone(),
        });
        upper_outputs.push(Arc::new(ResolvedColumn::new(
            take_id(&mut next)?, format!("__combined_sum_{index}"), None,
            decomposition.combine_result_type.clone(),
        ).with_nullable(true)));
    }
    let mut upper_fields = schema.fields[..groups.len()].to_vec();
    upper_fields.extend(upper_outputs.iter().cloned());
    let upper = LogicalPlan::Aggregate {
        input: Box::new(joined),
        grouping_sets: vec![upper_groups],
        aggs: upper_aggs,
        schema: Box::new(VeinSchema::new(upper_fields)),
    };
    let mut projection = schema.fields[..groups.len()].iter().cloned()
        .map(LogicalExpr::Column).collect::<Vec<_>>();
    for (wide, original) in upper_outputs.iter().zip(&schema.fields[groups.len()..]) {
        let value = LogicalExpr::Column(Arc::clone(wide));
        projection.push(if wide.data_type == original.data_type { value } else {
            LogicalExpr::Cast { expr: Box::new(value), target_type: original.data_type.clone() }
        });
    }
    Some(LogicalPlan::Project { input: Box::new(upper), exprs: projection, schema: schema.clone() })
}

pub(in crate::rules::partial_aggregate_pushdown::inner) fn add_group(
    column: &ResolvedColumnRef,
    next: &mut usize,
    replacements: &mut HashMap<ColumnId, ResolvedColumnRef>,
    grouped_ids: &mut HashSet<ColumnId>,
    groups: &mut Vec<LogicalExpr>,
    fields: &mut Vec<ResolvedColumnRef>,
) -> Option<()> {
    if !grouped_ids.insert(column.id) { return Some(()); }
    let output = column.derived(take_id(next)?, column.name.clone(), column.qualifier.clone());
    replacements.insert(column.id, Arc::clone(&output));
    groups.push(LogicalExpr::Column(Arc::clone(column)));
    fields.push(output);
    Some(())
}

pub(in crate::rules::partial_aggregate_pushdown::inner) fn remap(expression: LogicalExpr, replacements: &HashMap<ColumnId, ResolvedColumnRef>) -> error::Result<LogicalExpr> {
    match expression {
        LogicalExpr::Column(column) => Ok(replacements.get(&column.id)
            .map_or(LogicalExpr::Column(Arc::clone(&column)), |output| LogicalExpr::Column(Arc::clone(output)))),
        other => other.map_children(&mut |child| remap(child, replacements)),
    }
}
