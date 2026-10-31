use super::*;
use crate::memory::QueryMemoryTracker;
use crate::operators::join::hash_join::BuildResult;
use common::statistics::{OperatorStatisticsHandle, QueryStatisticsContext};

impl JoinRuntimeFilterPlanner {
    pub(crate) fn build(
        &self,
        build: &BuildResult,
        memory: &QueryMemoryTracker,
        query_statistics: &QueryStatisticsContext,
        operator_statistics: Arc<OperatorStatisticsHandle>,
        node_id: u64,
    ) -> Result<Option<Arc<RuntimeFilterSet>>> {
        let BuildResult::InMemory(table) = build else {
            tracing::debug!(target: "vein.audit", event = "join_runtime_filter_skipped", node_id,
                reason = "spilled_build", "join runtime filter skipped");
            return Ok(None);
        };
        let build_hashes = table.runtime_filter_hashes();
        let indexed_build_keys = build_hashes.len();
        let context = JoinRuntimeFilterContext::collect(
            &self.source, table.len() as u64, build_hashes.len(), memory, query_statistics,
        );
        let JoinRuntimeFilterContext {
            context, effective_probe_rows, probe_rows_source, source_statistics_count,
            runtime_scan_observation_count, runtime_operators_with_output,
            runtime_operator_output_rows, runtime_operator_output_batches, runtime_source_bytes_observed,
        } = context;
        if !self.policy.should_build_candidates(&context) {
            tracing::info!(target: "vein.statistics", event = "join_runtime_filter_decision", node_id,
                build_rows = context.build_rows, build_keys = context.build_keys,
                probe_rows_estimate = ?context.probe_rows_estimate, effective_probe_rows, probe_rows_source,
                available_memory_bytes = context.available_memory_bytes, source_statistics_count,
                runtime_scan_observation_count, runtime_operators_with_output, runtime_operator_output_rows,
                runtime_operator_output_batches, runtime_source_bytes_observed,
                candidate_construction = "skipped", selected_filters = 0usize,
                reason = "policy_declined_setup", "join runtime filter decision");
            return Ok(None);
        }
        let build_key_bounds = table.runtime_key_bounds()?;
        let bounded_key_columns = build_key_bounds.iter().filter(|bounds| bounds.is_some()).count();
        let candidates = self.factory.build_filters(RuntimeFilterBuildInput {
            probe_columns: &self.columns, build_hashes, build_key_bounds, memory,
        })?;
        if candidates.is_empty() {
            tracing::debug!(target: "vein.audit", event = "join_runtime_filter_skipped", node_id,
                reason = "factory_declined", build_hashes = indexed_build_keys,
                "join runtime filter skipped");
            return Ok(None);
        }
        let candidate_names = candidates.iter().map(|filter| filter.name()).collect::<Vec<_>>();
        let indices = self.policy.select_filters(&context, &candidates)?;
        let selected = RuntimeFilterSet::from_selection_with_statistics(
            &candidates, &indices, operator_statistics,
        )?;
        if selected.is_empty() {
            tracing::info!(target: "vein.statistics", event = "join_runtime_filter_decision", node_id,
                build_rows = context.build_rows, build_keys = context.build_keys,
                probe_rows_estimate = ?context.probe_rows_estimate, effective_probe_rows, probe_rows_source,
                available_memory_bytes = context.available_memory_bytes, source_statistics_count,
                runtime_scan_observation_count, runtime_operators_with_output, runtime_operator_output_rows,
                runtime_operator_output_batches, runtime_source_bytes_observed,
                candidate_construction = "completed", candidate_filters = ?candidate_names,
                selected_filters = 0usize, reason = "policy_selected_no_filters",
                "join runtime filter decision");
            return Ok(None);
        }
        let selected = Arc::new(selected);
        tracing::info!(target: "vein.statistics", event = "join_runtime_filter_decision", node_id,
            build_rows = context.build_rows, build_keys = context.build_keys,
            probe_rows_estimate = ?context.probe_rows_estimate, effective_probe_rows, probe_rows_source,
            available_memory_bytes = context.available_memory_bytes, source_statistics_count,
            runtime_scan_observation_count, runtime_operators_with_output, runtime_operator_output_rows,
            runtime_operator_output_batches, runtime_source_bytes_observed,
            candidate_construction = "completed", candidate_filters = ?candidate_names,
            filter_names = ?selected.names(), selected_filters = selected.len(), key_columns = self.columns.len(),
            indexed_build_keys, bounded_key_columns, filter_bytes = selected.memory_bytes(),
            reason = "policy_selected_candidates", "join runtime filter decision");
        Ok(Some(selected))
    }
}
