//! Cost-gated partial aggregation over an inner equijoin.

mod cost;
mod double_eager;
mod eligibility;
mod projection;
mod rewrite;
#[cfg(test)]
mod tests;

use error::Result;
use plan::LogicalPlan;

use crate::context::OptimizerContext;
use crate::rule::{OptimizerRule, RuleType};

/// Pushes mergeable grouped state to one join input before an INNER join.
pub struct InnerAggregatePushdownRule;

impl OptimizerRule for InnerAggregatePushdownRule {
    fn name(&self) -> &str { "InnerAggregatePushdownRule" }

    fn rule_type(&self) -> RuleType { RuleType::CostBased }

    fn apply(
        &self,
        plan: &LogicalPlan,
        context: &OptimizerContext,
    ) -> Result<Option<LogicalPlan>> {
        let normalized = projection::inline_over_join(plan);
        let plan = normalized.as_ref().unwrap_or(plan);
        let Some(candidate) = eligibility::analyze(plan, context) else { return Ok(None) };
        if let Some(rewritten) = double_eager::apply(plan, &candidate, context) {
            return Ok(Some(rewritten));
        }
        if !eligibility::one_sided_grouping_is_reductive(plan, &candidate) {
            return Ok(None);
        }
        if !cost::passes(plan, candidate.side, context) { return Ok(None); }
        Ok(rewrite::apply(plan, &candidate))
    }
}
