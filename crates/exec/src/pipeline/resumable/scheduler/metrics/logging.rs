use super::PipelineTaskMetrics;
use crate::pipeline::resumable::WaitCategory;
use std::sync::atomic::Ordering;

impl PipelineTaskMetrics {
    pub(in crate::pipeline::resumable) fn log_blocked(&self, stage: usize, category: WaitCategory) {
        let operator = self.stages.get(stage);
        tracing::debug!(target: "vein.audit", event = "resumable_pipeline_blocked",
            query_id = %self.query_id, pipeline_id = self.pipeline_id,
            task_id = %format_args!("{:#x}", self.task_id), worker_slot = self.worker_slot,
            operator_id = operator.map_or(0, |metric| metric.operator_id),
            operator = operator.map_or("none", |metric| metric.operator),
            phase = operator.map_or("none", |metric| metric.phase), block_reason = category.label(),
            turns = self.turns.load(Ordering::Relaxed), "resumable pipeline blocked");
    }

    pub(in crate::pipeline::resumable) fn log_progress(&self, state: &'static str) {
        let stage = self.active_stage.load(Ordering::Relaxed);
        let active = self.stages.get(stage);
        let query_metrics = self.query.snapshot();
        tracing::debug!(target: "vein.audit", event = "resumable_pipeline_progress",
            query_id = %self.query_id, pipeline_id = self.pipeline_id, task_id = %format_args!("{:#x}", self.task_id),
            worker_slot = self.worker_slot, turns = self.turns.load(Ordering::Relaxed), state,
            operator_id = active.map_or(0, |metric| metric.operator_id),
            operator = active.map_or("none", |metric| metric.operator),
            phase = active.map_or("none", |metric| metric.phase),
            rows_out = active.map_or(0, |metric| metric.handle.output_rows()),
            batches_out = active.map_or(0, |metric| metric.handle.output_batches()),
            result_reserved_bytes = query_metrics.result_buffer_reserved_bytes,
            result_retained_bytes = query_metrics.result_buffer_retained_bytes,
            result_pending_batches = query_metrics.result_buffer_pending_batches,
            result_queued_batches = query_metrics.result_buffer_queued_batches,
            "resumable pipeline progress");
    }

    pub(in crate::pipeline::resumable) fn log_completed(&self) {
        self.log_progress("finished");
        for stage in &self.stages {
            tracing::debug!(target: "vein.audit", event = "resumable_operator_metrics",
                query_id = %self.query_id, pipeline_id = self.pipeline_id,
                task_id = %format_args!("{:#x}", self.task_id), worker_slot = self.worker_slot,
                operator_id = stage.operator_id, operator = stage.operator, phase = stage.phase,
                input_batches = stage.inputs.value(), input_rows = stage.input_rows.value(),
                output_batches = stage.handle.output_batches(), output_rows = stage.handle.output_rows(),
                steps = stage.steps.value(), blocks = stage.blocks.value(), wakes = stage.wakes.value(),
                blocks_io = stage.blocks_by_category[0].value(),
                blocks_result_capacity = stage.blocks_by_category[1].value(),
                blocks_consumer = stage.blocks_by_category[2].value(),
                blocks_external = stage.blocks_by_category[3].value(),
                blocks_other = stage.blocks_by_category[4].value(),
                io_wait_ns = stage.wait_ns[0].value(), result_capacity_wait_ns = stage.wait_ns[1].value(),
                consumer_wait_ns = stage.wait_ns[2].value(), external_wait_ns = stage.wait_ns[3].value(),
                other_wait_ns = stage.wait_ns[4].value(), elapsed_ns = stage.handle.elapsed_ns(),
                "bounded resumable operator metrics");
        }
    }
}
