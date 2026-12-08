//! Query-scoped adaptive checkpoint storage and replay.
mod registry;
mod relation;
mod pipeline;
mod statistics;
#[cfg(test)]
mod tests;

pub use registry::{IntermediateSourceRegistration, IntermediateSourceRegistry};
pub use relation::{IntermediateRelation, IntermediateRelationSource};
#[cfg(test)]
pub(crate) use relation::resumable::IntermediateRelationKernel;
pub(crate) use pipeline::CheckpointPipelineProvider;
pub(crate) use relation::resumable::IntermediateSourceBinding;

use crate::runtime::TaskMetrics;

/// Materialized producer output retained for adaptive replanning.
pub struct CheckpointTaskResult {
    /// Replayable output with its original Arrow schema and query memory leases.
    pub relation: IntermediateRelation,
    /// Exact rows sealed by the producer.
    pub row_count: u64,
    /// Metrics reported by the producer task.
    pub metrics: TaskMetrics,
}
