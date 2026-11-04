//! Provider-defined work units shared by independently resumable scan workers.
use super::{ScanCursor, ScanStage};
use crate::operators::source::scan::ScanWorkerState;
use crate::runtime::filter::RuntimeFilterSet;
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use common::identifiers::TaskId;
use common::protocol::{DataSource, ExecuteTask};
use common::{Result, VeinError};
use futures::StreamExt;
use futures::stream::select_all;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Shared morsel ownership; file formats retain authority over unit boundaries.
pub struct ScanWorkQueue {
    builder: Arc<dyn ExecutorBuilder>,
    pending: Mutex<VecDeque<DataSource>>,
    count: usize,
    parallelism: usize,
    task_id: TaskId,
    attempt: u32,
    scope: Arc<QueryExecutionResources>,
    filters: Option<Arc<RuntimeFilterSet>>,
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
            parallelism,
            pending: Mutex::new(units.into()),
            task_id: task.task_id,
            attempt: task.attempt,
            scope,
            filters,
        }))
    }
    /// Number of planned units, available without opening any source reader.
    pub fn work_units(&self) -> usize { self.count }

    /// Creates independent local cursor state sharing exactly-once work claims.
    pub fn cursor(self: &Arc<Self>) -> ScanCursor<'static> {
        self.cursor_for_readers(self.parallelism)
    }

    /// Creates bounded reader fan-in for this pipeline worker's resource share.
    pub fn cursor_for_readers(self: &Arc<Self>, readers: usize) -> ScanCursor<'static> {
        let readers = readers.min(self.parallelism).min(self.count);
        let cursors = (0..readers).map(|_| self.reader_cursor()).collect::<Vec<_>>();
        select_all(cursors).boxed()
    }

    fn reader_cursor(self: &Arc<Self>) -> ScanCursor<'static> {
        let queue = Arc::clone(self);
        Box::pin(async_stream::try_stream! {
            let worker = Arc::new(ScanWorkerState::default());
            loop {
                if queue.scope.cancellation().is_cancelled() { Err(VeinError::cancelled())?; }
                let Some(unit) = queue.claim()? else { break };
                let source = queue.builder.build_source_with_query_context(
                    &unit, queue.task_id, queue.attempt, queue.filters.as_deref(),
                    Some(Arc::clone(queue.scope.statistics_context())), Arc::clone(&worker))?;
                let mut cursor = source.into_cursor()?;
                while let Some(view) = cursor.next().await { yield view?; }
            }
        })
    }

    /// Creates a scheduler source without consuming work until its first step.
    pub fn stage(self: &Arc<Self>) -> ScanStage {
        ScanStage::new(self.cursor(), self.scope.cancellation().clone())
    }

    /// Creates a stage whose concurrent readers are assigned by its pipeline slot.
    pub fn stage_for_readers(self: &Arc<Self>, readers: usize) -> ScanStage {
        ScanStage::new(self.cursor_for_readers(readers), self.scope.cancellation().clone())
    }

    fn claim(&self) -> Result<Option<DataSource>> {
        Ok(self.pending.lock()
            .map_err(|_| VeinError::internal("scan cursor work queue poisoned"))?.pop_front())
    }
}
