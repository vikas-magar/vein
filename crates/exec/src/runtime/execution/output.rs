use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::result::{FetchResult, ResultConsumer, ResultWait, ResultWaitGuard};
use crate::runtime::{QueryExecutionResources, QueryExecutionTelemetry};
use super::OutputDelivery;
use common::{Result, VeinError};
use futures::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

pub(super) struct DrainedOutput {
    pub rows: u64,
    pub batches: Vec<DataChunkView>,
}

struct ConsumerWait(Arc<QueryExecutionTelemetry>);
impl Drop for ConsumerWait {
    fn drop(&mut self) { self.0.finish_consumer_wait(); }
}

pub(super) async fn drain(
    mut consumer: ResultConsumer,
    delivery: OutputDelivery,
    resources: Arc<QueryExecutionResources>,
) -> Result<DrainedOutput> {
    let mut output = DrainedOutput { rows: 0, batches: Vec::new() };
    loop {
        let batch = match consumer.try_fetch()? {
            FetchResult::Batch(batch) => batch,
            FetchResult::Pending(wait) => {
                wait_for_result(wait, &resources).await?;
                continue;
            }
            FetchResult::Finished => {
                consumer.finish_delivery()?;
                break;
            }
        };
        output.rows = output.rows.checked_add(batch.view().num_rows() as u64)
            .ok_or_else(|| VeinError::internal("task output row count overflow"))?;
        let view = batch.view().clone();
        drop(batch);
        match &delivery {
            OutputDelivery::Collect => output.batches.push(view),
            OutputDelivery::Stream(sender) => sender.send_async(view).await
                .map_err(|error| VeinError::internal(format!("task output channel closed: {error}")))?,
        }
    }
    Ok(output)
}

async fn wait_for_result(wait: ResultWait, resources: &Arc<QueryExecutionResources>) -> Result<()> {
    let telemetry = Arc::clone(resources.telemetry());
    telemetry.begin_consumer_wait();
    let _measurement = ConsumerWait(telemetry);
    let mut wait = Some(wait);
    let mut registration: Option<ResultWaitGuard> = None;
    poll_fn(|context| {
        if registration.take().is_some() { return Poll::Ready(Ok(())); }
        let reason = wait.take().expect("result readiness is registered once");
        match reason.register(context.waker().clone()) {
            Ok(guard) => { registration = Some(guard); Poll::Pending }
            Err(error) => Poll::Ready(Err(error)),
        }
    }).await
}
