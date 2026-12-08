//! Builds lower aggregates on both join inputs and weights repeated states.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use functions::AggregateMultiplicity;
use parser::ast::{expr::BinaryOp, pipe_op::JoinType};
use plan::{ColumnId, LogicalExpr, LogicalPlan, PlanTraversal, ResolvedColumn, ResolvedColumnRef, VeinSchema};

use super::super::eligibility::{Candidate, Side};
use super::super::rewrite::{add_group, remap};
use super::projection::final_projection;
use crate::rules::partial_aggregate_pushdown::rewrite::{max_column_id, take_id};

struct LowerSide {
    plan: Box<LogicalPlan>,
    row_count: ResolvedColumnRef,
    partials: Vec<ResolvedColumnRef>,
}

pub(super) fn apply(plan: &LogicalPlan, candidate: &Candidate) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate { input, grouping_sets, schema, .. } = plan else { return None };
    let [groups] = grouping_sets.as_slice() else { return None };
    let LogicalPlan::Join { left, right, on: Some(on), .. } = input.as_ref() else { return None };
    let mut next = max_column_id(plan)?.checked_add(1)?;
    let mut replacements = HashMap::new();
    let left_lower = lower_side(left, Side::Left, groups, candidate, &mut next, &mut replacements)?;
    let right_lower = lower_side(right, Side::Right, groups, candidate, &mut next, &mut replacements)?;

    let LowerSide { plan: left_plan, row_count: left_count, partials: left_partials } = left_lower;
    let LowerSide { plan: right_plan, row_count: right_count, partials: right_partials } = right_lower;

    let remapped_on = remap(on.clone(), &replacements).ok()?;
    let mut join_fields = left_plan.schema().fields.clone();
    join_fields.extend(right_plan.schema().fields.iter().cloned());
    let joined = LogicalPlan::Join {
        join_type: JoinType::Inner,
        left: left_plan,
        right: right_plan,
        on: Some(remapped_on),
        using: Vec::new(),
        schema: Box::new(VeinSchema::new(join_fields)),
    };

    let upper_groups = groups.iter().cloned()
        .map(|group| remap(group, &replacements).ok()).collect::<Option<Vec<_>>>()?;
    let (partials, repeated_by) = if candidate.side.is_left() {
        (left_partials, right_count)
    } else {
        (right_partials, left_count)
    };
    let mut upper_aggs = Vec::with_capacity(candidate.aggregates.len());
    let mut upper_outputs = Vec::with_capacity(candidate.aggregates.len());
    for (index, (call, partial)) in candidate.aggregates.iter().zip(&partials).enumerate() {
        if call.decomposition.multiplicity != AggregateMultiplicity::Linear { return None; }
        let weighted = multiply(
            LogicalExpr::Column(Arc::clone(partial)),
            LogicalExpr::Column(repeated_by.clone()),
        )?;
        let decomposition = &call.decomposition;
        upper_aggs.push(LogicalExpr::FunctionCall {
            name: decomposition.combine_function.clone(),
            args: vec![weighted],
            is_aggregate: true,
            distinct: false,
            return_type: decomposition.combine_result_type.clone(),
        });
        upper_outputs.push(Arc::new(ResolvedColumn::new(
            take_id(&mut next)?, format!("__double_eager_sum_{index}"), None,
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
    Some(final_projection(upper, groups.len(), schema, &upper_outputs))
}

fn multiply(left: LogicalExpr, right: LogicalExpr) -> Option<LogicalExpr> {
    let left_type = left.data_type();
    let right_type = right.data_type();
    let (left_type, right_type) = match types::coercion::decimal_multiplication_operands(
        &left_type,
        &right_type,
    ) {
        Some(types) => types,
        None => {
            let common = types::unify_types(&left_type, &right_type).ok()?;
            (common.clone(), common)
        }
    };
    let left = cast(left, left_type);
    let right = cast(right, right_type);
    let return_type = types::coercion::decimal_arithmetic_result_type(
        types::coercion::DecimalArithmeticOp::Multiply,
        &left.data_type(),
        &right.data_type(),
    ).ok()?.unwrap_or_else(|| left.data_type());
    Some(LogicalExpr::BinaryOp {
        left: Box::new(left),
        op: BinaryOp::Multiply,
        right: Box::new(right),
        return_type,
    })
}

fn cast(expression: LogicalExpr, target_type: types::VeinDataType) -> LogicalExpr {
    if expression.data_type() == target_type {
        expression
    } else {
        LogicalExpr::Cast { expr: Box::new(expression), target_type }
    }
}

fn lower_side(
    input: &LogicalPlan,
    side: Side,
    groups: &[LogicalExpr],
    candidate: &Candidate,
    next: &mut usize,
    replacements: &mut HashMap<ColumnId, ResolvedColumnRef>,
) -> Option<LowerSide> {
    let input_ids = input.schema().fields.iter().map(|field| field.id).collect::<HashSet<_>>();
    let mut lower_groups = Vec::new();
    let mut fields = Vec::new();
    let mut grouped = HashSet::new();
    for key in &candidate.keys {
        add_group(key.on(side), next, replacements, &mut grouped, &mut lower_groups, &mut fields)?;
    }
    for group in groups {
        let LogicalExpr::Column(column) = group else { return None };
        if input_ids.contains(&column.id) {
            add_group(column, next, replacements, &mut grouped, &mut lower_groups, &mut fields)?;
        }
    }

    let row_count = Arc::new(ResolvedColumn::new(
        take_id(next)?, format!("__double_eager_rows_{}", if side.is_left() { 0 } else { 1 }), None,
        types::VeinDataType::Int64,
    ).with_nullable(false));
    fields.push(Arc::clone(&row_count));
    let mut aggregates = vec![LogicalExpr::FunctionCall {
        name: "count".into(),
        args: Vec::new(),
        is_aggregate: true,
        distinct: false,
        return_type: types::VeinDataType::Int64,
    }];
    let mut partials = Vec::new();
    if side.is_left() == candidate.side.is_left() {
        for (index, call) in candidate.aggregates.iter().enumerate() {
            let decomposition = &call.decomposition;
            let output = Arc::new(ResolvedColumn::new(
                take_id(next)?, format!("__double_eager_partial_{index}"), None,
                decomposition.partial_result_type.clone(),
            ).with_nullable(true));
            aggregates.push(LogicalExpr::FunctionCall {
                name: decomposition.partial_function.clone(),
                args: call.arguments.clone(),
                is_aggregate: true,
                distinct: false,
                return_type: decomposition.partial_result_type.clone(),
            });
            fields.push(Arc::clone(&output));
            partials.push(output);
        }
    }
    Some(LowerSide {
        plan: Box::new(LogicalPlan::Aggregate {
            input: Box::new(input.clone()),
            grouping_sets: vec![lower_groups],
            aggs: aggregates,
            schema: Box::new(VeinSchema::new(fields)),
        }),
        row_count,
        partials,
    })
}
