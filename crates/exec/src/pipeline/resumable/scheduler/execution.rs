use super::super::executor::{PipelineExecutor, PipelineStep};
use super::lease::Lease;
use super::{PipelineScheduler, SchedulerStep, WaitRegistrar};
use common::Result;
use common::time::Instant;
use std::num::NonZeroUsize;

impl<R: WaitRegistrar> PipelineScheduler<R> {
    pub(super) fn run(&self, budget: NonZeroUsize) -> Result<SchedulerStep> {
        let Some(mut lease) = self.core.claim() else { return self.core.outcome() };
        drop(lease.registration.take());
        if self.core.lock().terminal.is_some() {
            lease.committed = true;
            return self.core.outcome();
        }
        let notify = match self.turn(&mut lease, budget) {
            Ok(notify) => notify,
            Err(error) => {
                // Record before Lease::drop retires state or wakes another worker.
                self.core.fail(error);
                return self.core.outcome();
            }
        };
        drop(lease);
        if notify { self.core.notify.wake_by_ref(); }
        Ok(match self.core.outcome()? {
            SchedulerStep::Idle => SchedulerStep::Progress,
            outcome => outcome,
        })
    }

    fn turn(&self, lease: &mut Lease<R::Registration>, budget: NonZeroUsize) -> Result<bool> {
        if lease.executor.is_none() {
            let instance = lease.definition.create_worker_for_slot(
                lease.worker_slot, lease.worker_count,
            )?;
            lease.executor = Some(PipelineExecutor::new_with_metrics(instance, lease.metrics.clone()));
        }
        let executor = lease.executor.as_mut().unwrap();
        if let Some(token) = lease.token.take() { executor.resume(&token)?; }
        let started = Instant::now();
        let result = executor.execute(budget);
        let compute_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let yielded = matches!(&result, Ok(PipelineStep::Runnable));
        if let Some(metrics) = &lease.metrics {
            if metrics.turn(compute_ns, yielded) {
                metrics.log_progress(if yielded { "yielded" } else { "advanced" });
            }
        }
        Ok(match result? {
            PipelineStep::Runnable => lease.requeue(),
            PipelineStep::Finished => lease.complete(),
            PipelineStep::Blocked { token, reason } => {
                let stage = token.stage();
                lease.token = Some(token);
                let category = reason.category();
                if let Some(metrics) = &lease.metrics {
                    if metrics.block(stage, category) { metrics.log_blocked(stage, category); }
                }
                let Some(waker) = lease.begin_wait(stage, category)? else { return Ok(false) };
                let registration = self.registrar.register(reason, waker)?;
                lease.park(registration)
            }
        })
    }
}
