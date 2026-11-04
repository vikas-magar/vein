//! Cardinality guards for partial-aggregation placement, matching DuckDB's conservative policy.

use plan::{LogicalPlan, PlanTraversal};

use crate::context::OptimizerContext;
use crate::estimation::{EstimateConfidence, EstimateSource};

const MIN_AGGREGATE_TO_DIMENSION_RATIO: f64 = 4.0;
const MIN_JOIN_RETENTION: f64 = 0.7;
const MAX_SMALL_GROUP_COUNT: f64 = 2048.0;
const MIN_SMALL_COLLAPSE: f64 = 2.0;
const MIN_LARGE_COLLAPSE: f64 = 8.0;

pub(super) fn passes(plan: &LogicalPlan, aggregate_side: super::eligibility::Side, context: &OptimizerContext) -> bool {
    let LogicalPlan::Aggregate { input, .. } = plan else { return false };
    let LogicalPlan::Join { left, right, .. } = input.as_ref() else { return false };
    let (aggregate, dimension) = if aggregate_side.is_left() { (left, right) } else { (right, left) };
    let Some(aggregate_rows) = rows(context, aggregate) else { return true };
    let Some(join_rows) = rows(context, input) else { return true };
    if join_rows < MIN_JOIN_RETENTION * aggregate_rows { return false; }
    rows(context, dimension).is_none_or(|dimension_rows| {
        aggregate_rows >= MIN_AGGREGATE_TO_DIMENSION_RATIO * dimension_rows
    })
}

fn rows(context: &OptimizerContext, plan: &LogicalPlan) -> Option<f64> {
    context.estimate_plan(plan).last()?.rows.value()
}

pub(super) fn double_eager_passes(plan: &LogicalPlan, context: &OptimizerContext) -> bool {
    let LogicalPlan::Aggregate { input, .. } = plan else { return false };
    let LogicalPlan::Join { left, right, .. } = input.as_ref() else { return false };
    let estimates = context.estimate_plan(input);
    let left_nodes = subtree_node_count(left);
    let right_nodes = subtree_node_count(right);
    let (Some(left_estimate), Some(right_estimate), Some(join_estimate)) = (
        estimates.get(left_nodes.saturating_sub(1)).map(|node| node.rows),
        estimates.get(left_nodes.saturating_add(right_nodes).saturating_sub(1)).map(|node| node.rows),
        estimates.last().map(|node| node.rows),
    ) else { return false };
    if left_estimate.confidence < EstimateConfidence::Statistics
        || right_estimate.confidence < EstimateConfidence::Statistics
        || join_estimate.source != EstimateSource::Join
    {
        return false;
    }
    let (Some(left_rows), Some(right_rows), Some(join_rows)) =
        (left_estimate.value(), right_estimate.value(), join_estimate.value()) else { return false };
    if left_rows <= 0.0 || right_rows <= 0.0 || join_rows <= 0.0 { return false; }
    let effective_groups = ((left_rows * right_rows) / join_rows)
        .max(1.0).min(left_rows.min(right_rows));
    let required_collapse = if effective_groups <= MAX_SMALL_GROUP_COUNT {
        MIN_SMALL_COLLAPSE
    } else {
        MIN_LARGE_COLLAPSE
    };
    left_rows >= required_collapse * effective_groups
        && right_rows >= required_collapse * effective_groups
}

fn subtree_node_count(root: &LogicalPlan) -> usize {
    let mut pending = vec![root];
    let mut count = 0;
    while let Some(node) = pending.pop() {
        count += 1;
        pending.extend(node.children());
    }
    count
}
