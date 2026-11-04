//! Two-sided partial aggregation with join-multiplicity correction.

mod rewrite;
mod projection;
#[cfg(test)]
mod tests;

use plan::LogicalPlan;

use super::eligibility::Candidate;
use crate::context::OptimizerContext;

pub(super) fn apply(
    plan: &LogicalPlan,
    candidate: &Candidate,
    context: &OptimizerContext,
) -> Option<LogicalPlan> {
    if !candidate.aggregates.iter().all(|call|
        call.decomposition.multiplicity == functions::AggregateMultiplicity::Linear)
    {
        return None;
    }
    if !super::cost::double_eager_passes(plan, context) { return None; }
    rewrite::apply(plan, candidate)
}
