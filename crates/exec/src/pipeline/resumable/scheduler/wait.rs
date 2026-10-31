use super::core::{Core, TaskState};
use super::lease::Lease;
use std::sync::{Arc, Weak};
use std::task::Wake;

pub(super) struct TaskWake<G> {
    pub(super) core: Weak<Core<G>>,
    pub(super) id: usize,
    pub(super) generation: u64,
}

impl<G: Send + 'static> Wake for TaskWake<G> {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let Some(core) = self.core.upgrade() else {
            return;
        };
        let (notify, wake) = {
            let mut state = core.lock();
            if state.terminal.is_some() {
                return;
            }
            let task = &mut state.tasks[self.id];
            if task.generation != self.generation {
                return;
            }
            match task.state {
                TaskState::Registering => {
                    if task.notified { (false, None) } else {
                        task.notified = true;
                        (false, take_wait(task))
                    }
                }
                TaskState::Parked => {
                    task.state = TaskState::Ready;
                    let wake = take_wait(task);
                    state.ready.push_back(self.id);
                    (true, wake)
                }
                _ => (false, None),
            }
        };
        if let Some((metrics, stage, category, elapsed_ns)) = wake {
            metrics.wake(stage, category, elapsed_ns);
        }
        if notify {
            tracing::debug!(target: "vein.audit", event = "resumable_task_woken",
                task_id = self.id, generation = self.generation, "resumable task woken");
            core.notify.wake_by_ref();
        }
    }
}

fn take_wait<G>(task: &mut super::core::Task<G>) -> Option<(Arc<super::PipelineTaskMetrics>, usize, crate::pipeline::resumable::WaitCategory, u64)> {
    let started = task.wait_started.take()?;
    let metrics = task.metrics.as_ref()?.clone();
    Some((metrics, task.wait_stage, task.wait_category,
        started.elapsed().as_nanos().min(u64::MAX as u128) as u64))
}

impl<G: Send + 'static> Lease<G> {
    pub fn park(&mut self, registration: G) -> bool {
        let mut registration = Some(registration);
        let notify = {
            let mut state = self.core.lock();
            self.committed = true;
            if state.terminal.is_some() {
                false
            } else {
                let task = &mut state.tasks[self.id];
                task.executor = self.executor.take();
                task.token = self.token.take();
                task.registration = registration.take();
                let ready = task.notified;
                task.state = if ready {
                    TaskState::Ready
                } else {
                    TaskState::Parked
                };
                if ready {
                    state.ready.push_back(self.id);
                }
                ready
            }
        };
        // Cancellation during registration must not drop a guard under the lock.
        drop(registration);
        tracing::debug!(target: "vein.audit", event = "resumable_task_parked",
            task_id = self.id, pipeline_id = self.definition.id().0, immediately_ready = notify,
            "resumable task wait published");
        notify
    }
}
