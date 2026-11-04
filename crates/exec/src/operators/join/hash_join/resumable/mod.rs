//! Canonical join state shared by the bounded build and probe pipeline phases.
mod build_state;
mod build;
mod probe;
mod runtime_filters;

use crate::memory::QueryMemoryTracker;
use crate::operators::join::hash_join::BuildResult;
use crate::operators::join::hash_join::BuildSink;
use crate::operators::join::hash_table::HashTable;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{self, BatchProcessor};
use crate::pipeline::resumable::{ErasedResumableOperator, InputProperties, OperatorCapabilities,
                                 OperatorMetadata, OperatorRole, OrderingGuarantee, ParallelismCapability, PartitioningGuarantee};
use crate::runtime::join_utils::{join_keys, join_outputs, join_type, join_types};
use common::protocol::{JoinPlan, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};
pub(crate) use runtime_filters::JoinRuntimeFilterPublication;
use std::any::Any;
use std::sync::{Arc, Mutex};

#[cfg(test)]
mod tests;

/// Query-scoped state for a join's build barrier and resumable probe cursor.
pub(crate) struct JoinPipelineState {
    plan: Arc<JoinPlan>,
    metadata: Arc<OperatorMetadata>,
    tracker: QueryMemoryTracker,
    build_result: Arc<Mutex<Option<BuildResult>>>,
    parallel_build: Mutex<Option<HashTable>>,
    in_memory_table: Arc<Mutex<Option<Arc<HashTable>>>>,
    residual: Option<Arc<dyn BatchProcessor>>,
    runtime_filters: Option<Arc<JoinRuntimeFilterPublication>>,
}

impl JoinPipelineState {
    pub(crate) fn new(
        plan: JoinPlan,
        metadata: Arc<OperatorMetadata>,
        tracker: QueryMemoryTracker,
        residual: Option<Arc<dyn BatchProcessor>>,
    ) -> Result<Self> {
        Self::new_with_runtime_filters(plan, metadata, tracker, residual, None)
    }

    pub(crate) fn new_with_runtime_filters(
        plan: JoinPlan,
        metadata: Arc<OperatorMetadata>,
        tracker: QueryMemoryTracker,
        residual: Option<Arc<dyn BatchProcessor>>,
        runtime_filters: Option<Arc<JoinRuntimeFilterPublication>>,
    ) -> Result<Self> {
        if metadata.role != OperatorRole::Transform || metadata.children.len() != 2 {
            return Err(VeinError::planning("join requires probe and build inputs", None));
        }
        if plan.residual.is_some() != residual.is_some() {
            return Err(VeinError::planning("join residual program and processor must be bound together", None));
        }
        let probe = join_keys(&plan.probe_keys);
        let build = join_keys(&plan.build_keys);
        if probe.columns.len() != build.columns.len() {
            return Err(VeinError::planning("join key sides have different widths", None));
        }
        Ok(Self {
            plan: Arc::new(plan),
            metadata,
            tracker,
            build_result: Arc::new(Mutex::new(None)),
            parallel_build: Mutex::new(None),
            in_memory_table: Arc::new(Mutex::new(None)),
            residual,
            runtime_filters,
        })
    }

    fn validate_phase(phase: PipelinePhase) -> Result<()> {
        match phase {
            PipelinePhase::Sink(port) if port.index() == 1 => Ok(()),
            PipelinePhase::Transform(port) if port.index() == 0 => Ok(()),
            _ => Err(VeinError::invalid_input("join supports build sink port 1 and probe transform port 0")),
        }
    }
}

impl PipelineOperatorState for JoinPipelineState {
    fn capabilities(&self, phase: PipelinePhase) -> Result<OperatorCapabilities> {
        Self::validate_phase(phase)?;
        let parallelism = match phase {
            PipelinePhase::Sink(_) if self.can_parallelize_in_memory_join()? => {
                ParallelismCapability::CombineLocalState
            }
            PipelinePhase::Sink(_) => ParallelismCapability::SerialWithCombine,
            PipelinePhase::Transform(_) if self.can_parallelize_in_memory_join()? => {
                ParallelismCapability::CombineLocalState
            }
            PipelinePhase::Transform(_) => ParallelismCapability::Serial,
            _ => unreachable!("join phase validated above"),
        };
        Ok(OperatorCapabilities::new(vec![InputProperties::any(); 2],
                                     OrderingGuarantee::Unknown, PartitioningGuarantee::Unknown, parallelism))
    }

    fn create_stage(&self, phase: PipelinePhase) -> Result<Box<dyn ErasedResumableOperator>> {
        Self::validate_phase(phase)?;
        let stage: Box<dyn ErasedResumableOperator> = match phase {
            PipelinePhase::Sink(_) => {
                let probe_keys = join_keys(&self.plan.probe_keys);
                let build_keys = join_keys(&self.plan.build_keys);
                let sink = if self.tracker.is_unlimited() {
                    BuildSink::with_memory_tracker(probe_keys, build_keys, self.tracker.clone())?
                } else {
                    let build_types = join_types(&self.plan.build_types);
                    BuildSink::with_spill_support(
                        probe_keys, build_keys, &build_types, self.tracker.clone(),
                    )?
                };
                resumable::erase_operator(build::JoinBuildStage::new(sink), &self.metadata, phase)?
            }
            PipelinePhase::Transform(_) => {
                if self.can_parallelize_in_memory_join()? {
                    self.publish_parallel_build()?;
                }
                let columns = self.plan.residual.as_ref().map(|r| join_outputs(&r.input_columns));
                let operator = probe::JoinProbeCoordinator::new(
                    Arc::clone(&self.build_result), self.plan.as_ref().clone(),
                    Arc::clone(&self.in_memory_table),
                    self.tracker.clone(), join_keys(&self.plan.build_keys),
                    join_keys(&self.plan.probe_keys), columns, self.residual.clone(),
                )?;
                resumable::erase_operator(operator, &self.metadata, phase)?
            }
            _ => unreachable!("join phase validated above"),
        };
        Ok(stage)
    }

    fn combine_stage(&self, phase: PipelinePhase, local: Box<dyn Any + Send>) -> Result<()> {
        Self::validate_phase(phase)?;
        match phase {
            PipelinePhase::Sink(_) => {
                let result = local.downcast::<BuildResult>()
                    .map_err(|_| VeinError::invalid_input("join build stage returned invalid local state"))?;
                if self.can_parallelize_in_memory_join()? {
                    self.combine_parallel_build(*result)
                } else {
                    self.publish_build_result(*result)
                }
            }
            PipelinePhase::Transform(_) => local.downcast::<()>().map(|_| ())
                .map_err(|_| VeinError::invalid_input("join probe stage returned invalid local state")),
            _ => unreachable!("join phase validated above"),
        }
    }
}

impl JoinPipelineState {
    fn can_parallelize_in_memory_join(&self) -> Result<bool> {
        Ok(self.tracker.is_unlimited()
            && matches!(join_type(self.plan.join_type)?, crate::operators::join::rows::JoinType::Inner | crate::operators::join::rows::JoinType::Left))
    }
}
