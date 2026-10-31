//! Provider-defined work units shared by independently resumable scan workers.
use super::{ScanCursor, ScanStage};
use crate::operators::source::scan::ScanWorkerState;
use crate::pipeline::DataChunkView;
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use crate::runtime::filter::RuntimeFilterSet;
use common::{Result, VeinError};
use common::protocol::{DataSource, ExecuteTask};
use common::identifiers::TaskId;
use futures::{StreamExt, stream::{BoxStream, SelectAll}};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Shared morsel ownership; file formats retain authority over unit boundaries.
pub struct ScanWorkQueue {
    builder: Arc<dyn ExecutorBuilder>,
    pending: Mutex<VecDeque<DataSource>>,
    count: usize,
    task_id: TaskId,
    attempt: u32,
    scope: Arc<QueryExecutionResources>,
    filters: Option<Arc<RuntimeFilterSet>>,
    parallelism: usize,
}
impl ScanWorkQueue {
    /// Plans work once using the existing provider, metadata and filter contracts.
    pub fn prepare(builder: Arc<dyn ExecutorBuilder>, source: &DataSource, task: &ExecuteTask,
                   scope: Arc<QueryExecutionResources>, filters: Option<Arc<RuntimeFilterSet>>) -> Result<Arc<Self>> {
        scope.validate_task(task)?;
        let parallelism = builder.max_parallelism().max(1);
        let units = builder.partition_scan_source_with_runtime_filters(
            source, parallelism, filters.as_deref())?;
        Ok(Arc::new(Self {
            builder,
            count: units.len(),
            pending: Mutex::new(units.into()),
            task_id: task.task_id,
            attempt: task.attempt,
            scope,
            filters,
            parallelism,
        }))
    }
    /// Number of planned units, available without opening any source reader.
    pub fn work_units(&self) -> usize { self.count }

    /// Creates independent local cursor state sharing exactly-once work claims.
    pub fn cursor(self: &Arc<Self>) -> ScanCursor<'static> {
        let queue = Arc::clone(self);
        Box::pin(async_stream::try_stream! {
            let worker = Arc::new(ScanWorkerState::default());
            let mut active = SelectAll::<BoxStream<'static, ScanEvent>>::new();
            let mut active_count = 0;
            loop {
                if queue.scope.cancellation().is_cancelled() { Err(VeinError::cancelled())?; }
                while active_count < queue.parallelism {
                    let Some(unit) = queue.claim()? else { break };
                    let source = queue.builder.build_source_with_query_context(
                        &unit, queue.task_id, queue.attempt, queue.filters.as_deref(),
                        Some(Arc::clone(queue.scope.statistics_context())), Arc::clone(&worker))?;
                    active.push(cursor_events(source.into_cursor()?));
                    active_count += 1;
                }
                if active_count == 0 { break; }
                match active.next().await {
                    Some(ScanEvent::Batch(batch)) => yield batch?,
                    Some(ScanEvent::Finished) => active_count -= 1,
                    None => break,
                }
            }
        })
    }

    /// Creates a scheduler source without consuming work until its first step.
    pub fn stage(self: &Arc<Self>) -> ScanStage {
        ScanStage::new(self.cursor(), self.scope.cancellation().clone())
    }

    fn claim(&self) -> Result<Option<DataSource>> {
        Ok(self.pending.lock()
            .map_err(|_| VeinError::internal("scan cursor work queue poisoned"))?.pop_front())
    }
}

enum ScanEvent {
    Batch(Result<DataChunkView>),
    Finished,
}

fn cursor_events(mut cursor: ScanCursor<'static>) -> BoxStream<'static, ScanEvent> {
    Box::pin(async_stream::stream! {
        while let Some(batch) = cursor.next().await {
            yield ScanEvent::Batch(batch);
        }
        yield ScanEvent::Finished;
    })
}
