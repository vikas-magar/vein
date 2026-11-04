use super::super::executable::ExecutablePipeline;
use super::super::executor::{PipelineExecutor, ResumeToken};
use super::PipelineTaskMetrics;
use super::core::{Core, TaskState, Terminal};
use crate::pipeline::resumable::WaitCategory;
use common::time::Instant;
use common::{Result, VeinError};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::Waker;

/// Removing local state from its slot is the exclusive execution lease.
/// Unwinding a worker turn terminates the scheduler rather than orphaning a task.
pub(super) struct Lease<G> {
    pub core: Arc<Core<G>>,
    pub id: usize,
    pub definition: Arc<ExecutablePipeline>,
    pub worker_slot: usize,
    pub worker_count: NonZeroUsize,
    pub metrics: Option<Arc<PipelineTaskMetrics>>,
    pub executor: Option<PipelineExecutor>,
    pub token: Option<ResumeToken>,
    pub registration: Option<G>,
    pub committed: bool,
}

impl<G> Core<G> {
    pub fn claim(self: &Arc<Self>) -> Option<Lease<G>> {
        let mut state = self.lock();
        if state.terminal.is_some() {
            return None;
        }
        let id = state.ready.pop_front()?;
        let task = &mut state.tasks[id];
        debug_assert!(task.state == TaskState::Ready);
        task.state = TaskState::Running;
        Some(Lease {
            core: Arc::clone(self),
            id,
            definition: Arc::clone(&task.definition),
            worker_slot: task.worker_slot,
            worker_count: task.worker_count,
            metrics: task.metrics.clone(),
            executor: task.executor.take(),
            token: task.token.take(),
            registration: task.registration.take(),
            committed: false,
        })
    }
}

impl<G: Send + 'static> Lease<G> {
    pub fn begin_wait(&mut self, stage: usize, category: WaitCategory) -> Result<Option<Waker>> {
        let mut state = self.core.lock();
        if state.terminal.is_some() {
            self.committed = true;
            return Ok(None);
        }
        let task = &mut state.tasks[self.id];
        task.generation = task.generation.checked_add(1)
            .ok_or_else(|| VeinError::internal("scheduler wait generation overflow"))?;
        task.state = TaskState::Registering;
        task.notified = false;
        task.wait_started = Some(Instant::now());
        task.wait_stage = stage;
        task.wait_category = category;
        Ok(Some(Waker::from(Arc::new(super::wait::TaskWake {
            core: Arc::downgrade(&self.core),
            id: self.id,
            generation: task.generation,
        }))))
    }

    pub fn requeue(&mut self) -> bool {
        let mut state = self.core.lock();
        self.committed = true;
        if state.terminal.is_some() {
            return false;
        }
        let task = &mut state.tasks[self.id];
        task.executor = self.executor.take();
        task.state = TaskState::Ready;
        state.ready.push_back(self.id);
        true
    }
}

impl<G> Drop for Lease<G> {
    fn drop(&mut self) {
        if !self.committed {
            self.core.stop(Terminal::Failed);
        }
    }
}
