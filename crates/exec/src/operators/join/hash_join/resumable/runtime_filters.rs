//! Join-build publication into the exact dependent scan's query-plan slot.
use crate::memory::QueryMemoryTracker;
use crate::operators::join::hash_table::HashTable;
use crate::pipeline::resumable::OperatorNodeId;
use crate::pipeline::resumable::executable::OperatorPreparationContext;
use crate::runtime::ExecutorBuilder;
use crate::runtime::filter::{JoinRuntimeFilterPlanner, RuntimeFilterRegistry};
use common::protocol::{JoinPlan, PhysicalPlanNode};
use common::Result;
use common::statistics::{OperatorStatisticsHandle, QueryStatisticsContext};
use std::sync::Arc;

pub(crate) struct JoinRuntimeFilterPublication {
    planner: JoinRuntimeFilterPlanner,
    scan: OperatorNodeId,
    registry: Arc<RuntimeFilterRegistry>,
    statistics: Arc<QueryStatisticsContext>,
    operator_statistics: Arc<OperatorStatisticsHandle>,
    join: OperatorNodeId,
}

impl JoinRuntimeFilterPublication {
    pub(crate) fn prepare(
        builder: &dyn ExecutorBuilder,
        probe: &PhysicalPlanNode,
        plan: &JoinPlan,
        context: &OperatorPreparationContext,
        join: OperatorNodeId,
        operator: &'static str,
    ) -> Result<Option<Arc<Self>>> {
        let Some(planner) = JoinRuntimeFilterPlanner::prepare(builder, probe, plan, join.get())? else {
            return Ok(None);
        };
        let scan = context.canonical_node_id(planner.scan_pointer())?;
        Ok(Some(Arc::new(Self {
            planner,
            scan,
            registry: context.runtime_filter_registry()?,
            statistics: context.statistics_context(),
            operator_statistics: context.operator_statistics(join, operator)?,
            join,
        })))
    }

    pub(crate) fn publish(&self, table: &Arc<HashTable>, memory: &QueryMemoryTracker) -> Result<()> {
        let build = crate::operators::join::hash_join::BuildResult::InMemory(Arc::clone(table));
        let Some(filters) = self.planner.build(
            &build, memory, &self.statistics, Arc::clone(&self.operator_statistics), self.join.get(),
        )? else { return Ok(()); };
        self.registry.publish(self.scan, filters)
    }
}
