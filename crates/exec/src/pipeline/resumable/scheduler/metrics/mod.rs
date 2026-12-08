mod logging;

use super::super::executable::ExecutablePipeline;
use crate::pipeline::resumable::WaitCategory;
use crate::runtime::QueryExecutionTelemetry;
use common::identifiers::{QueryId, TaskId};
use common::protocol::PhysicalPlanOperator;
use common::protocol::pipeline_graph::PipelinePhase;
use common::statistics::{
    OperatorCounter, OperatorStatisticsHandle, OperatorStatisticsIdentity, QueryStatisticsContext,
};
use common::{Result, VeinError};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

pub(in crate::pipeline::resumable) struct PipelineTaskMetrics {
    query_id: QueryId,
    pipeline_id: usize,
    task_id: u128,
    worker_slot: usize,
    turns: AtomicU64,
    active_stage: AtomicUsize,
    query: Arc<QueryExecutionTelemetry>,
    stages: Vec<StageMetrics>,
}

struct StageMetrics {
    operator_id: u64,
    operator: &'static str,
    phase: &'static str,
    handle: Arc<OperatorStatisticsHandle>,
    steps: OperatorCounter,
    inputs: OperatorCounter,
    input_rows: OperatorCounter,
    blocks: OperatorCounter,
    blocks_by_category: [OperatorCounter; 5],
    wakes: OperatorCounter,
    wait_ns: [OperatorCounter; 5],
}

impl PipelineTaskMetrics {
    pub(in crate::pipeline::resumable) fn new(
        pipeline: &ExecutablePipeline,
        worker_slot: usize,
        query_id: QueryId,
        query: Arc<QueryExecutionTelemetry>,
        statistics: &QueryStatisticsContext,
    ) -> Result<Arc<Self>> {
        let task_id = TaskId::new().into_raw();
        let stages = pipeline
            .stages()
            .iter()
            .map(|stage| {
                let operator_id = stage.node_id().get();
                let node_id = u32::try_from(operator_id)
                    .ok()
                    .filter(|id| *id != u32::MAX)
                    .ok_or_else(|| {
                        VeinError::planning(
                            "operator id exceeds statistics identity capacity",
                            None,
                        )
                    })?;
                let handle = statistics.register_operator(
                    OperatorStatisticsIdentity { node_id, task_id },
                    "resumable_operator",
                );
                let counter = |name| handle.register_counter(name);
                let phase = stage.definition().phase();
                Ok(StageMetrics {
                    operator_id,
                    operator: operator_label(&stage.definition().node().operator),
                    phase: phase_label(phase),
                    steps: counter("resumable_stage_steps"),
                    inputs: counter("resumable_input_batches"),
                    input_rows: counter("resumable_input_rows"),
                    blocks: counter("resumable_blocks"),
                    blocks_by_category: [
                        counter("resumable_blocks_io"),
                        counter("resumable_blocks_result_capacity"),
                        counter("resumable_blocks_consumer"),
                        counter("resumable_blocks_external"),
                        counter("resumable_blocks_other"),
                    ],
                    wakes: counter("resumable_stage_wakes"),
                    wait_ns: [
                        counter("resumable_wait_io_ns"),
                        counter("resumable_wait_result_capacity_ns"),
                        counter("resumable_wait_consumer_ns"),
                        counter("resumable_wait_external_ns"),
                        counter("resumable_wait_other_ns"),
                    ],
                    handle,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Self {
            query_id,
            pipeline_id: pipeline.id().0,
            task_id,
            worker_slot,
            turns: AtomicU64::new(0),
            active_stage: AtomicUsize::new(0),
            query,
            stages,
        }))
    }

    pub(in crate::pipeline::resumable) fn turn(&self, compute_ns: u64, yielded: bool) -> bool {
        self.query.record_turn(compute_ns, yielded);
        let turn = self.turns.fetch_add(1, Ordering::Relaxed) + 1;
        turn == 1 || turn % 256 == 0
    }

    pub(in crate::pipeline::resumable) fn step(&self, stage: usize, elapsed_ns: u64) {
        if let Some(metrics) = self.stages.get(stage) {
            metrics.steps.add(1);
            metrics.handle.record_elapsed_ns(elapsed_ns);
            self.active_stage.store(stage, Ordering::Relaxed);
        }
    }

    pub(in crate::pipeline::resumable) fn input_elapsed(&self, stage: usize, elapsed_ns: u64) {
        if let Some(metrics) = self.stages.get(stage) {
            metrics.handle.record_elapsed_ns(elapsed_ns);
        }
    }

    pub(in crate::pipeline::resumable) fn input(&self, stage: usize, rows: usize) {
        if let Some(metrics) = self.stages.get(stage) {
            metrics.inputs.add(1);
            metrics.input_rows.add(rows as u64);
        }
    }

    pub(in crate::pipeline::resumable) fn output(&self, stage: usize, rows: usize) {
        if let Some(metrics) = self.stages.get(stage) {
            metrics.handle.record_output(rows as u64);
        }
    }

    pub(in crate::pipeline::resumable) fn block(
        &self,
        stage: usize,
        category: WaitCategory,
    ) -> bool {
        if let Some(metrics) = self.stages.get(stage) {
            metrics.blocks.add(1);
            metrics.blocks_by_category[category.index()].add(1);
            self.query.record_block(category);
            self.active_stage.store(stage, Ordering::Relaxed);
        }
        let turn = self.turns.load(Ordering::Relaxed);
        turn == 1 || turn % 256 == 0
    }

    pub(in crate::pipeline::resumable) fn wake(
        &self,
        stage: usize,
        category: WaitCategory,
        elapsed_ns: u64,
    ) {
        self.query.record_wake();
        self.query.record_wait_duration(category, elapsed_ns);
        if let Some(metrics) = self.stages.get(stage) {
            metrics.wakes.add(1);
            metrics.wait_ns[category.index()].add(elapsed_ns);
        }
    }
}

fn phase_label(phase: PipelinePhase) -> &'static str {
    match phase {
        PipelinePhase::Source => "source",
        PipelinePhase::Transform(_) => "transform",
        PipelinePhase::Sink(_) => "sink",
        PipelinePhase::Finalize => "finalize",
    }
}
fn operator_label(operator: &PhysicalPlanOperator) -> &'static str {
    match operator {
        PhysicalPlanOperator::Extension { .. } => "extension",
        PhysicalPlanOperator::Pipeline { .. } => "scan",
        PhysicalPlanOperator::Transform { .. } => "transform",
        PhysicalPlanOperator::Join { .. } => "join",
        PhysicalPlanOperator::Aggregate { .. } => "aggregate",
        PhysicalPlanOperator::Distinct { .. } => "distinct",
        PhysicalPlanOperator::Sort { .. } => "sort",
        PhysicalPlanOperator::Limit { .. } => "limit",
        PhysicalPlanOperator::Sink { .. } => "sink",
    }
}
