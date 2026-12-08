use super::super::{ErasedResumableOperator, OperatorCapabilities, OperatorMetadata};
use super::WorkerExecutionContext;
use common::Result;
use common::protocol::PhysicalPlanNode;
use common::protocol::pipeline_graph::PipelinePhase;
use common::statistics::{OperatorStatisticsHandle, OperatorStatisticsIdentity, QueryStatisticsContext};
use common::VeinError;
use std::any::Any;
use std::sync::Arc;

/// Query-scoped resources available while built-in operator state is prepared.
pub struct OperatorPreparationContext {
    query: Arc<crate::runtime::QueryExecutionResources>,
    task_identity: u128,
    index: Option<Arc<super::super::prepared::CanonicalPlanIndex>>,
    runtime_filters: Option<Arc<crate::runtime::filter::RuntimeFilterRegistry>>,
}

impl OperatorPreparationContext {
    /// Binds operator construction to the owning query's resource scope.
    pub fn new(query: Arc<crate::runtime::QueryExecutionResources>, task_identity: u128) -> Self {
        Self { query, task_identity, index: None, runtime_filters: None }
    }

    pub(super) fn for_plan(
        &self,
        index: Arc<super::super::prepared::CanonicalPlanIndex>,
    ) -> Self {
        Self {
            query: Arc::clone(&self.query),
            task_identity: self.task_identity,
            index: Some(index),
            runtime_filters: Some(Arc::default()),
        }
    }

    /// Shares the query memory and spill accounting authority with an operator.
    pub fn memory_tracker(&self) -> crate::memory::QueryMemoryTracker {
        self.query.memory_tracker().clone()
    }

    /// Shared statistics authority for runtime decisions and feedback.
    pub fn statistics_context(&self) -> Arc<QueryStatisticsContext> {
        Arc::clone(self.query.statistics_context())
    }

    /// Resolves a lineage pointer to its exact canonical scan identity.
    pub fn canonical_node_id(&self, pointer: usize) -> Result<super::super::OperatorNodeId> {
        self.index.as_ref()
            .ok_or_else(|| VeinError::internal("operator context is not bound to a canonical plan"))?
            .id_from_pointer(pointer)
    }

    /// Registry shared by join publication and dependent scan preparation.
    pub(crate) fn runtime_filter_registry(
        &self,
    ) -> Result<Arc<crate::runtime::filter::RuntimeFilterRegistry>> {
        self.runtime_filters.as_ref().cloned()
            .ok_or_else(|| VeinError::internal("operator context has no plan runtime-filter registry"))
    }

    /// Registers feedback under the canonical operator and current task identity.
    pub fn operator_statistics(
        &self,
        node: super::super::OperatorNodeId,
        operator: &'static str,
    ) -> Result<Arc<OperatorStatisticsHandle>> {
        let node_id = u32::try_from(node.get())
            .map_err(|_| VeinError::planning("operator id exceeds statistics identity capacity", None))?;
        Ok(self.query.statistics_context().register_operator(
            OperatorStatisticsIdentity { node_id, task_id: self.task_identity }, operator,
        ))
    }
}

/// Query-owned state shared by every phase of one canonical operator.
///
/// Creating a local stage must not execute input or resolve registrations.
pub trait PipelineOperatorState: Send + Sync {
    /// Validates support and declares properties for a particular phase.
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities>;
    /// Creates a worker-local stage referencing this shared query state.
    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>>;
    /// Creates a stage with its stable pipeline worker slot.
    fn create_stage_for_worker(
        &self,
        phase: PipelinePhase,
        _worker: WorkerExecutionContext,
    ) -> Result<Box<dyn ErasedResumableOperator>> {
        self.create_stage(phase)
    }
    /// Consumes completed worker state when combination is declared.
    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()>;
}

/// Construction boundary for canonical built-in operators.
///
/// Registered extensions use the same state interface through their bound factory.
pub trait PipelineOperatorProvider: Send + Sync {
    /// Binds one canonical node once for all its requested phases.
    fn prepare(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
    ) -> Result<Arc<dyn PipelineOperatorState>>;

    /// Binds a built-in node with its query-scoped resources when it needs them.
    fn prepare_with_context(
        &self,
        node: &Arc<PhysicalPlanNode>,
        metadata: Arc<OperatorMetadata>,
        phases: &[PipelinePhase],
        _context: &OperatorPreparationContext,
    ) -> Result<Arc<dyn PipelineOperatorState>> {
        self.prepare(node, metadata, phases)
    }
}
