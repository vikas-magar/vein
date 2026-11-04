//! The optimizer pipeline: applies rules bottom-up until a fixpoint.
//!
//! # Algorithm
//!
//! One *sweep* applies every heuristic rule to the whole plan:
//!
//! 1. Rewrite the tree bottom-up with a single rule (children are rewritten
//!    before the parent, so a rule always sees folded subtrees).
//! 2. A rule reports whether it changed anything.
//!
//! Sweeps repeat while any rule changed the plan, up to
//! [`MAX_SWEEPS`]. Convergence is structural: two plans that are
//! [`PartialEq`]-equal are considered identical.

use std::cell::Cell;
use std::sync::Arc;
use common::time::Instant;

use common::statistics::QueryStatisticsContext;
use error::{Result, VeinError};
use functions::AggregateDecompositionProvider;
use plan::{LogicalPlan, PlanTraversal};

use crate::context::{
    CatalogStatisticsProvider, FilterPlacementVisibility, OptimizationDiagnostics, OptimizerConfig,
    OptimizerContext, QueryStatisticsProvider, RuleExecution, StatisticsProvider,
};
use crate::rule::{OptimizerRule, RuleType};
use crate::rules::{CheckpointAggregateDomainRule, CheckpointJoinFilterRule};
use crate::rules::join_order::JoinOrderRule;
use crate::rules::{
    ColumnPruningRule, ConstantFoldingRule, ExistsDecorrelationRule, ExpressionSimplificationRule,
    FilterNormalizationRule, FilterTransitivityRule, InSubqueryJoinRule,
    JoinOnPredicatePushdownRule, JoinPredicateTransitivityRule, OuterJoinSimplificationRule,
    InnerAggregatePushdownRule, OwnerOuterCountPushdownRule, PredicatePushdownRule, ScalarAggregateDecorrelationRule,
    ScanFilterPushdownRule, ScanStatisticsPruningRule, SemiJoinPlacementRule,
};

/// The engine-facing optimizer seam.
///
/// The binder produces a [`LogicalPlan`]; an implementation of this trait
/// rewrites it into a cheaper equivalent plan. The reference implementation
/// is [`OptimizerPipeline`], but the seam allows swapping in rule pipelines
/// or, in the future, cost-based optimizers without touching the engine.
pub trait Optimizer: Send + Sync {
    /// Optimizes the given logical plan.
    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan>;
}

/// An ordered, extensible collection of rules driven to a fixpoint.
#[derive(Clone)]
pub struct OptimizerPipeline {
    rules: Vec<Arc<dyn OptimizerRule>>,
    config: OptimizerConfig,
    statistics: Arc<dyn StatisticsProvider>,
    aggregate_decompositions: Option<Arc<dyn AggregateDecompositionProvider>>,
}

impl OptimizerPipeline {
    /// Creates a pipeline from the given rules.
    pub fn new(rules: Vec<Arc<dyn OptimizerRule>>) -> Self {
        Self {
            rules,
            config: OptimizerConfig::default(),
            statistics: Arc::new(CatalogStatisticsProvider),
            aggregate_decompositions: None,
        }
    }

    /// Sets the optimizer configuration.
    pub fn with_config(mut self, config: OptimizerConfig) -> Self {
        self.config = config;
        self
    }

    /// Installs a statistics source shared by all planning estimates.
    pub fn with_statistics_provider(mut self, provider: Arc<dyn StatisticsProvider>) -> Self {
        self.statistics = provider;
        self
    }

    /// Installs aggregate capabilities from the engine's active function catalog.
    pub fn with_aggregate_decomposition_provider(
        mut self,
        provider: Arc<dyn AggregateDecompositionProvider>,
    ) -> Self {
        self.aggregate_decompositions = Some(provider);
        self
    }

    /// Appends a rule to the pipeline.
    ///
    /// Rules run in insertion order within a sweep; later rules observe the
    /// output of earlier ones.
    pub fn with_rule(mut self, rule: Arc<dyn OptimizerRule>) -> Self {
        self.rules.push(rule);
        self
    }

    /// The default production pipeline: heuristic rewrites followed by
    /// bounded statistics-driven join-order selection.
    ///
    /// Installs constant folding followed by expression simplification.
    pub fn production() -> Self {
        Self::new(vec![
            Arc::new(ConstantFoldingRule),
            Arc::new(ExpressionSimplificationRule),
            Arc::new(FilterNormalizationRule),
            Arc::new(FilterTransitivityRule),
            Arc::new(ScanStatisticsPruningRule),
            Arc::new(JoinPredicateTransitivityRule),
            Arc::new(CheckpointJoinFilterRule),
            Arc::new(CheckpointAggregateDomainRule),
            Arc::new(InSubqueryJoinRule),
            Arc::new(ExistsDecorrelationRule),
            Arc::new(ScalarAggregateDecorrelationRule),
            Arc::new(OuterJoinSimplificationRule::default()),
            Arc::new(SemiJoinPlacementRule::default()),
            Arc::new(PredicatePushdownRule),
            Arc::new(JoinOnPredicatePushdownRule),
            Arc::new(OwnerOuterCountPushdownRule),
            Arc::new(ScanFilterPushdownRule),
            Arc::new(ColumnPruningRule),
            Arc::new(JoinOrderRule::default()),
            Arc::new(InnerAggregatePushdownRule),
        ])
    }
}

impl Default for OptimizerPipeline {
    /// [`production`](Self::production) as the default pipeline.
    fn default() -> Self {
        Self::production()
    }
}

impl OptimizerPipeline {
    /// Optimizes a plan and returns rule execution diagnostics.
    pub fn optimize_with_diagnostics(
        &self,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, OptimizationDiagnostics)> {
        self.optimize_with_statistics_provider(plan, Arc::clone(&self.statistics))
    }

    /// Optimizes using the query-scoped metadata and runtime statistics context.
    pub fn optimize_with_statistics_context(
        &self,
        plan: LogicalPlan,
        statistics: Arc<QueryStatisticsContext>,
    ) -> Result<(LogicalPlan, OptimizationDiagnostics)> {
        self.optimize_with_statistics_provider(
            plan,
            Arc::new(QueryStatisticsProvider::new(statistics)),
        )
    }

    fn optimize_with_statistics_provider(
        &self,
        plan: LogicalPlan,
        statistics: Arc<dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, OptimizationDiagnostics)> {
        let mut context = OptimizerContext::with_statistics_provider(self.config.clone(), statistics);
        if let Some(provider) = &self.aggregate_decompositions {
            context = context.with_aggregate_decomposition_provider(Arc::clone(provider));
        }
        let rules: Vec<_> = self
            .rules
            .iter()
            .filter(|rule| rule.rule_type() == RuleType::Heuristic)
            .collect();
        let cost_rules: Vec<_> = self
            .rules
            .iter()
            .filter(|rule| rule.rule_type() == RuleType::CostBased)
            .collect();

        let predicate_lineage = crate::context::PredicateLineage::capture(&plan);
        let mut diagnostics = OptimizationDiagnostics::default();
        let mut current = plan;
        tracing::info!(
            target: "vein.audit",
            event = "optimizer_started",
            rule_count = rules.len(),
            cost_rule_count = cost_rules.len(),
            max_sweeps = context.config().max_sweeps,
            "optimizer_started"
        );

        for sweep in 1..=context.config().max_sweeps {
            let mut next = current;
            let mut changed = false;

            for rule in &rules {
                let started = Instant::now();
                let (result, any_changed, _) = apply_rule(rule.as_ref(), next, &context)?;
                next = result;
                changed |= any_changed;
                let elapsed = started.elapsed();
                tracing::debug!(
                    target: "vein.optimizer",
                    event = "optimizer_rule_applied",
                    rule = rule.name(),
                    phase = ?rule.phase(),
                    sweep,
                    changed = any_changed,
                    duration_us = elapsed.as_micros() as u64,
                    "optimizer_rule_applied"
                );
                diagnostics.rule_executions.push(RuleExecution {
                    rule_name: rule.name().to_string(),
                    phase: rule.phase(),
                    sweep,
                    changed: any_changed,
                    elapsed,
                });
                if any_changed {
                    tracing::trace!(
                        target: "vein.optimizer",
                        event = "optimizer_plan_after_rule",
                        rule = rule.name(),
                        phase = ?rule.phase(),
                        sweep,
                        plan = %plan::display::format_plan(&next),
                        "optimizer_plan_after_rule"
                    );
                }
            }

            diagnostics.sweeps = sweep;
            if !changed {
                let mut optimized = next;
                let mut cost_rewrite_changed_plan = false;
                for rule in &cost_rules {
                    let started = Instant::now();
                    let (result, any_changed, join_decisions) =
                        apply_rule(rule.as_ref(), optimized, &context)?;
                    optimized = result;
                    cost_rewrite_changed_plan |= any_changed;
                    diagnostics.join_order_decisions.extend(join_decisions);
                    let elapsed = started.elapsed();
                    tracing::debug!(
                        target: "vein.optimizer",
                        event = "optimizer_rule_applied",
                        rule = rule.name(),
                        phase = ?rule.phase(),
                        sweep,
                        changed = any_changed,
                        duration_us = elapsed.as_micros() as u64,
                        "optimizer_rule_applied"
                    );
                    diagnostics.rule_executions.push(RuleExecution {
                        rule_name: rule.name().to_string(),
                        phase: rule.phase(),
                        sweep,
                        changed: any_changed,
                        elapsed,
                    });
                }
                if cost_rewrite_changed_plan {
                    let pruning_rule = ColumnPruningRule;
                    let started = Instant::now();
                    let (result, changed, _) = apply_rule(&pruning_rule, optimized, &context)?;
                    optimized = result;
                    let elapsed = started.elapsed();
                    tracing::info!(
                        target: "vein.audit",
                        event = "optimizer_post_cost_column_pruning",
                        changed,
                        duration_us = elapsed.as_micros() as u64,
                        "required columns refreshed after cost-based plan rewrite"
                    );
                    diagnostics.rule_executions.push(RuleExecution {
                        rule_name: format!("{} (post-cost)", pruning_rule.name()),
                        phase: pruning_rule.phase(),
                        sweep,
                        changed,
                        elapsed,
                    });
                }
                validate_lowered_subqueries(&optimized)?;
                diagnostics.cardinalities = context.estimate_plan(&optimized);
                diagnostics.predicate_placements = predicate_lineage.placements(&optimized);
                let filter_visibility = FilterPlacementVisibility::from_plan(&optimized);
                tracing::info!(
                    target: "vein.audit",
                    event = "optimizer_filter_placement",
                    scan_count = filter_visibility.scan_count,
                    scan_filter_count = filter_visibility.scan_filter_count,
                    residual_filter_count = filter_visibility.residual_filter_count,
                    left_join_count = filter_visibility.left_join_count,
                    left_join_with_on_count = filter_visibility.left_join_with_on_count,
                    semi_join_count = filter_visibility.semi_join_count,
                    anti_join_count = filter_visibility.anti_join_count,
                    semi_anti_left_scan_filter_count = filter_visibility.semi_anti_left_scan_filter_count,
                    semi_anti_right_scan_filter_count = filter_visibility.semi_anti_right_scan_filter_count,
                    filter_above_semi_anti_count = filter_visibility.filter_above_semi_anti_count,
                    "optimizer_filter_placement"
                );
                tracing::info!(
                    target: "vein.audit",
                    event = "optimizer_converged",
                    sweeps = sweep,
                    rule_executions = diagnostics.rule_executions.len(),
                    "optimizer_converged"
                );
                return Ok((optimized, diagnostics));
            }
            current = next;
        }

        Err(VeinError::planning(
            format!(
                "optimizer did not converge within {} sweeps",
                context.config().max_sweeps
            ),
            None,
        ))
    }
}

/// Prevents unsupported subqueries from reaching physical expression
/// compilation, where the resulting error lacks the owning operator context.
/// Supported scalar and EXISTS rewrites remove their subquery expressions
/// before this final invariant check.
fn validate_lowered_subqueries(plan: &LogicalPlan) -> Result<()> {
    let mut unsupported_owner = None;
    plan.for_each_expression(&mut |owner, expression| {
        if unsupported_owner.is_none() && !expression.subquery_plans().is_empty() {
            unsupported_owner = Some(owner);
        }
    });

    if let Some(owner) = unsupported_owner {
        return Err(VeinError::planning(
            format!("subquery expression in {owner} was not lowered by the optimizer"),
            None,
        ));
    }

    for child in plan.children() {
        validate_lowered_subqueries(child)?;
    }
    Ok(())
}

impl Optimizer for OptimizerPipeline {
    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        self.optimize_with_diagnostics(plan)
            .map(|(optimized, _)| optimized)
    }
}

/// Applies a single rule bottom-up to the whole plan.
///
/// Returns the rewritten plan and whether the rule changed anything.
fn apply_rule(
    rule: &dyn OptimizerRule,
    plan: LogicalPlan,
    context: &OptimizerContext,
) -> Result<(LogicalPlan, bool, Vec<crate::context::JoinOrderDecision>)> {
    if rule.is_plan_rule() {
        return rule.apply_owned_plan(plan, context);
    }

    let changed = Cell::new(false);
    let result = rewrite_bottom_up(plan, &mut |node| {
        let (rewritten, any_changed) = rule.apply_owned(node, context)?;
        changed.set(changed.get() || any_changed);
        Ok(rewritten)
    })?;
    Ok((result, changed.get(), Vec::new()))
}

/// Rewrites every node of the plan with `f`, children before parents.
fn rewrite_bottom_up<F>(plan: LogicalPlan, f: &mut F) -> Result<LogicalPlan>
where
    F: FnMut(LogicalPlan) -> Result<LogicalPlan>,
{
    let mapped = plan.map_children(&mut |child| Ok(Box::new(rewrite_bottom_up(*child, f)?)))?;
    f(mapped)
}

#[cfg(test)]
mod tests;
