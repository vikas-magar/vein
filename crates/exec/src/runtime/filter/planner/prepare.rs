use super::*;
use crate::runtime::ExecutorBuilder;
use common::protocol::{JoinPlan, PhysicalPlanNode};
use types::ColumnId;

pub(crate) struct JoinRuntimeFilterPlanner {
    pub(super) source: DataSource,
    pub(super) columns: Vec<ColumnId>,
    pub(super) scan_pointer: usize,
    pub(super) factory: Arc<dyn RuntimeFilterFactory>,
    pub(super) policy: Arc<dyn RuntimeFilterDecisionPolicy>,
}

impl JoinRuntimeFilterPlanner {
    pub(crate) fn scan_pointer(&self) -> usize { self.scan_pointer }

    pub(crate) fn prepare(
        builder: &dyn ExecutorBuilder,
        probe: &PhysicalPlanNode,
        plan: &JoinPlan,
        node_id: u64,
    ) -> Result<Option<Self>> {
        if !plan.join_type.allows_probe_filtering() {
            tracing::debug!(target: "vein.audit", event = "join_runtime_filter_skipped", node_id,
                reason = "join_kind_disallows_probe_filtering", "join runtime filter skipped");
            return Ok(None);
        }
        let Some(probe) = super::super::lineage::direct_scan_probe(probe, plan) else {
            tracing::debug!(target: "vein.audit", event = "join_runtime_filter_skipped", node_id,
                reason = "probe_lineage_or_scan_unsupported", "join runtime filter skipped");
            return Ok(None);
        };
        if !builder.supports_runtime_filter_pushdown(probe.source, &probe.columns) {
            tracing::debug!(target: "vein.audit", event = "join_runtime_filter_skipped", node_id,
                reason = "source_adapter_unsupported", "join runtime filter skipped");
            return Ok(None);
        }
        let Some(factory) = builder.runtime_filter_factory() else {
            tracing::debug!(target: "vein.audit", event = "join_runtime_filter_skipped", node_id,
                reason = "factory_unavailable", "join runtime filter skipped");
            return Ok(None);
        };
        Ok(Some(Self {
            source: probe.source.clone(),
            columns: probe.columns,
            scan_pointer: probe.node_pointer,
            factory,
            policy: builder.runtime_filter_decision_policy(),
        }))
    }
}
