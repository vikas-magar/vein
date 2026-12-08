//! Cardinality-reducing partial aggregates around outer joins.

mod eligibility;
mod inner;
mod rewrite;
#[cfg(test)]
mod tests;

use error::Result;
use plan::LogicalPlan;

use crate::context::OptimizerContext;
use crate::rule::{OptimizerRule, RuleType};

/// Pushes a right-side COUNT below a LEFT join when its exact semantics are provable.
pub struct OwnerOuterCountPushdownRule;

/// Pushes function-certified partial aggregates below safe inner equijoins.
pub use inner::InnerAggregatePushdownRule;

impl OptimizerRule for OwnerOuterCountPushdownRule {
    fn name(&self) -> &str {
        "OwnerOuterCountPushdownRule"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Heuristic
    }

    fn apply(
        &self,
        plan: &LogicalPlan,
        _context: &OptimizerContext,
    ) -> Result<Option<LogicalPlan>> {
        let Some(candidate) = eligibility::analyze(plan) else {
            return Ok(None);
        };
        Ok(rewrite::apply(plan, candidate))
    }
}
