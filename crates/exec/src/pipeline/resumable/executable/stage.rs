use super::super::OperatorCapabilities;
use super::PipelineOperatorState;
use common::protocol::pipeline_graph::PipelineStage;
use crate::pipeline::resumable::OperatorNodeId;
use std::sync::Arc;

/// Executable binding that retains canonical semantics and one shared state owner.
pub struct ExecutableStage {
    pub(super) node_id: OperatorNodeId,
    pub(super) definition: PipelineStage,
    pub(super) state: Arc<dyn PipelineOperatorState>,
    pub(super) capabilities: OperatorCapabilities,
}

impl ExecutableStage {
    /// Canonical operator identity shared by the physical tree and statistics.
    pub fn node_id(&self) -> OperatorNodeId { self.node_id }
    /// Borrows the canonical node, phase, input port and schemas.
    pub fn definition(&self) -> &PipelineStage { &self.definition }
    /// Declared phase requirements and output guarantees.
    pub fn capabilities(&self) -> &OperatorCapabilities { &self.capabilities }
}
