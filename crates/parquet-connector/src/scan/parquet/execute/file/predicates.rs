//! Installs either Parquet's late row filter or a view-selection filter.

use std::sync::Arc;

use common::Result;
use exec::operators::source::scan::ScanRequest;
use types::ResolvedColumnRef;

use super::pruning::ParquetScanBuilder;
use super::strategy::PredicateReadStrategy;
use crate::scan::parquet::metrics::ScanPredicateMetrics;
use crate::scan::parquet::predicate::{
    AdaptiveFilterOrder, EagerPredicatePipeline, PredicateStageMetrics,
    ScanPredicateContext, build_scan_predicates,
};

/// Predicate state shared with the streaming batch consumer.
pub(super) struct PredicateSetup {
    pub(super) stage_metrics: Vec<PredicateStageMetrics>,
    pub(super) has_row_filter: bool,
    pub(super) eager: Option<EagerPredicatePipeline>,
}

pub(super) fn pushed_filter_columns<'query>(request: &ScanRequest<'query>) -> Vec<&'query str> {
    let mut columns = Vec::new();
    if let Some(predicate) = request.pushdown {
        for column in predicate.stages.iter().flat_map(|stage| &stage.input.fields) {
            if !columns.contains(&column.name.as_str()) {
                columns.push(column.name.as_str());
            }
        }
    }
    columns
}

/// Installs a selected predicate path without changing predicate semantics.
pub(super) fn install(
    mut builder: ParquetScanBuilder,
    request: &ScanRequest<'_>,
    path: &str,
    read_fields: &[ResolvedColumnRef],
    strategy: PredicateReadStrategy,
    detailed_metrics_enabled: bool,
    predicate_metrics: &Arc<ScanPredicateMetrics>,
    adaptive_order: &mut Option<Arc<AdaptiveFilterOrder>>,
) -> Result<(ParquetScanBuilder, PredicateSetup)> {
    if strategy == PredicateReadStrategy::EagerSelection {
        let eager = EagerPredicatePipeline::build(
            request.pushdown, read_fields, request.projected, request.runtime_filters,
            request.registry, request.expression_kernels, detailed_metrics_enabled,
            Arc::clone(predicate_metrics),
        )?;
        let stage_metrics = eager.stage_metrics();
        let has_row_filter = eager.has_stages();
        return Ok((builder, PredicateSetup {
            stage_metrics,
            has_row_filter,
            eager: Some(eager),
        }));
    }

    let mut pipeline = build_scan_predicates(ScanPredicateContext {
        arrow_schema: builder.schema(),
        parquet_schema: builder.parquet_schema(),
        path,
        projected: request.projected,
        pushdown: request.pushdown,
        registry: request.registry,
        expression_kernels: request.expression_kernels,
        detailed_metrics_enabled,
        predicate_metrics,
        runtime_filters: request.runtime_filters,
        adaptive_order: adaptive_order.clone(),
    })?;
    *adaptive_order = pipeline.adaptive_order.clone();
    let setup = PredicateSetup {
        stage_metrics: pipeline.stage_metrics.clone(),
        has_row_filter: pipeline.has_row_filter,
        eager: None,
    };
    if let Some(row_filter) = pipeline.row_filter.take() {
        builder = builder.with_row_filter(row_filter);
    }
    Ok((builder, setup))
}
