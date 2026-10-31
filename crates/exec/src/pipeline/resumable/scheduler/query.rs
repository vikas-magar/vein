use super::{PipelineScheduler, PipelineTaskMetrics, WaitRegistrar};
use crate::runtime::QueryExecutionResources;
use common::{Result, VeinError};
use std::sync::Arc;

impl<R: WaitRegistrar> PipelineScheduler<R> {
    pub(in crate::pipeline::resumable) fn bind_query(&self, scope: &Arc<QueryExecutionResources>) -> Result<()> {
        let definitions = {
            let state = self.core.lock();
            if state.tasks.iter().any(|task| task.metrics.is_some()
                || !matches!(task.state, super::core::TaskState::Ready | super::core::TaskState::Dependencies))
            {
                return Err(VeinError::invalid_input("scheduler query telemetry must be bound before execution"));
            }
            state.tasks.iter().map(|task| {
                (Arc::clone(&task.definition), task.worker_slot)
            }).collect::<Vec<_>>()
        };
        let metrics = definitions.iter().map(|(pipeline, worker_slot)| {
            PipelineTaskMetrics::new(pipeline, *worker_slot, scope.query_id(),
                Arc::clone(scope.telemetry()), scope.statistics_context())
        }).collect::<Result<Vec<_>>>()?;

        let mut state = self.core.lock();
        if state.tasks.len() != metrics.len() || state.tasks.iter().any(|task| task.metrics.is_some()
            || !matches!(task.state, super::core::TaskState::Ready | super::core::TaskState::Dependencies))
        {
            return Err(VeinError::invalid_input("scheduler changed while query telemetry was being bound"));
        }
        for (task, metrics) in state.tasks.iter_mut().zip(metrics) { task.metrics = Some(metrics); }
        Ok(())
    }
}
