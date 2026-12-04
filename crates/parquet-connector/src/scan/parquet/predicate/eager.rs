//! Post-decode predicate evaluation that composes a zero-copy view selection.

use std::sync::Arc;

use arrow::array::Array;
use common::Result;
use common::time::Instant;
use common::protocol::ScanPredicate;
use error::VeinError;
use exec::expression::eval::{ExpressionKernelProvider, PreparedExpressionEvaluator};
use exec::pipeline::DataChunkView;
use exec::runtime::filter::{RuntimeFilterBinding, RuntimeFilterSet};
use functions::FunctionRegistry;
use types::ResolvedColumnRef;

use crate::scan::parquet::metrics::ScanPredicateMetrics;
use crate::scan::parquet::projection::read_positions;

use super::row_filter::PredicateStageMetrics;

enum Evaluator {
    Expression(PreparedExpressionEvaluator),
    Runtime(RuntimeFilterBinding),
}

struct Stage {
    positions: Vec<usize>,
    evaluator: Evaluator,
    metrics: Arc<ScanPredicateMetrics>,
}

/// Immutable evaluators reused for each batch in one file scan.
pub(in crate::scan::parquet) struct EagerPredicatePipeline {
    stages: Vec<Stage>,
    stage_metrics: Vec<PredicateStageMetrics>,
    metrics: Arc<ScanPredicateMetrics>,
    detailed: bool,
}

impl EagerPredicatePipeline {
    pub(in crate::scan::parquet) fn build(
        pushdown: Option<&ScanPredicate>,
        read_fields: &[ResolvedColumnRef],
        projected: &types::VeinSchema,
        runtime_filters: &RuntimeFilterSet,
        registry: &Arc<FunctionRegistry>,
        kernels: &Arc<dyn ExpressionKernelProvider>,
        detailed: bool,
        metrics: Arc<ScanPredicateMetrics>,
    ) -> Result<Self> {
        let mut stages = Vec::new();
        let mut stage_metrics = Vec::new();
        if let Some(pushdown) = pushdown {
            for (index, source) in pushdown.stages.iter().enumerate() {
                let positions = read_positions(read_fields, &source.input.fields)?;
                let evaluator = PreparedExpressionEvaluator::new(
                    source.predicate.clone(), Arc::clone(kernels), Arc::clone(registry));
                let stage_metrics_item = Arc::new(ScanPredicateMetrics::default());
                stage_metrics.push((index, source.predicate_count,
                                    source.input.fields.iter().map(|field| field.name.clone()).collect(),
                                    Arc::clone(&stage_metrics_item)));
                stages.push(Stage {
                    positions,
                    evaluator: Evaluator::Expression(evaluator),
                    metrics: stage_metrics_item,
                });
            }
        }
        if let Some(bindings) = runtime_filters.bind_stages(projected) {
            let start = stages.len();
            for (index, binding) in bindings.into_iter().enumerate() {
                let names = binding.filter_names();
                let positions = read_positions(read_fields, binding.columns())?;
                let stage_metrics_item = Arc::new(ScanPredicateMetrics::default());
                stage_metrics.push((start + index, names.len(),
                                    binding.columns().iter().map(|field| field.name.clone()).collect(),
                                    Arc::clone(&stage_metrics_item)));
                stages.push(Stage {
                    positions,
                    evaluator: Evaluator::Runtime(binding),
                    metrics: stage_metrics_item,
                });
            }
        }
        Ok(Self { stages, stage_metrics, metrics, detailed })
    }

    pub(in crate::scan::parquet) fn has_stages(&self) -> bool { !self.stages.is_empty() }

    pub(in crate::scan::parquet) fn stage_metrics(&self) -> Vec<PredicateStageMetrics> {
        self.stage_metrics.clone()
    }

    pub(in crate::scan::parquet) fn apply(&self, mut input: DataChunkView) -> Result<DataChunkView> {
        self.metrics.record_source_rows(input.num_rows());
        for stage in &self.stages {
            if input.num_rows() == 0 { break; }
            let narrow = Arc::new(input.project(&stage.positions)?);
            let started = self.detailed.then(Instant::now);
            let mask = match &stage.evaluator {
                Evaluator::Expression(evaluator) => evaluator.evaluate_boolean(&narrow)?,
                Evaluator::Runtime(binding) => binding.evaluate(&narrow)?,
            };
            if mask.len() != input.num_rows() {
                return Err(VeinError::internal(
                    "eager scan predicate returned a mask with a different row count"));
            }
            if let Some(started) = started {
                let kept = (0..mask.len())
                    .filter(|&row| mask.is_valid(row) && mask.value(row)).count();
                let bytes = narrow.source_array_footprint().1;
                stage.metrics.record_batch(input.num_rows(), kept, started.elapsed(), bytes);
            }
            input = input.filter_by_mask(&mask)?;
        }
        Ok(input)
    }
}

#[cfg(test)]
#[path = "eager_tests.rs"]
mod tests;
