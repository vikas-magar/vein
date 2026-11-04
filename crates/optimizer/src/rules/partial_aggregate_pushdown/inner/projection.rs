//! Inlines a safe row projection so aggregate placement can see its join.

use std::collections::{HashMap, HashSet};

use plan::{ColumnId, LogicalExpr, LogicalPlan, PlanTraversal};

pub(super) fn inline_over_join(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        input,
        grouping_sets,
        aggs,
        schema,
    } = plan
    else {
        return None;
    };
    let LogicalPlan::Project {
        input: source,
        exprs,
        schema: projected_schema,
    } = input.as_ref()
    else {
        return None;
    };
    if !matches!(source.as_ref(), LogicalPlan::Join { .. })
        || exprs.len() != projected_schema.fields.len()
        || exprs.iter().any(|expr| !safe_scalar(expr))
    {
        return None;
    }

    let input_ids = source
        .schema()
        .fields
        .iter()
        .map(|field| field.id)
        .collect::<HashSet<_>>();
    if exprs
        .iter()
        .any(|expr| !references_within(expr, &input_ids))
    {
        return None;
    }
    let expressions = projected_schema
        .fields
        .iter()
        .zip(exprs)
        .map(|(field, expr)| (field.id, expr.clone()))
        .collect::<HashMap<_, _>>();
    let grouping_sets = grouping_sets
        .iter()
        .map(|set| {
            set.iter()
                .cloned()
                .map(|expr| inline(expr, &expressions))
                .collect::<error::Result<Vec<_>>>()
        })
        .collect::<error::Result<Vec<_>>>()
        .ok()?;
    let aggs = aggs
        .iter()
        .cloned()
        .map(|expr| inline(expr, &expressions))
        .collect::<error::Result<Vec<_>>>()
        .ok()?;
    Some(LogicalPlan::Aggregate {
        input: source.clone(),
        grouping_sets,
        aggs,
        schema: schema.clone(),
    })
}

fn inline(
    expression: LogicalExpr,
    expressions: &HashMap<ColumnId, LogicalExpr>,
) -> error::Result<LogicalExpr> {
    match expression {
        LogicalExpr::Column(column) => match expressions.get(&column.id) {
            Some(LogicalExpr::Column(source)) if source.id == column.id => {
                Ok(LogicalExpr::Column(column))
            }
            Some(expression) => Ok(expression.clone()),
            None => Ok(LogicalExpr::Column(column)),
        },
        other => other.map_children(&mut |child| inline(child, expressions)),
    }
}

fn references_within(expression: &LogicalExpr, input_ids: &HashSet<ColumnId>) -> bool {
    match expression {
        LogicalExpr::Column(column) => input_ids.contains(&column.id),
        LogicalExpr::OuterColumn(_)
        | LogicalExpr::ScalarSubquery(_)
        | LogicalExpr::Exists { .. } => false,
        _ => expression
            .children()
            .into_iter()
            .all(|child| references_within(child, input_ids)),
    }
}

pub(super) fn safe_scalar(expression: &LogicalExpr) -> bool {
    match expression {
        LogicalExpr::Column(_) | LogicalExpr::Literal(_) => true,
        LogicalExpr::BinaryOp { left, right, .. } => safe_scalar(left) && safe_scalar(right),
        LogicalExpr::Cast { expr, .. } => safe_scalar(expr),
        _ => false,
    }
}
