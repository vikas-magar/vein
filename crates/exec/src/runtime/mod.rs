//! Query-scoped execution resources and the canonical resumable task driver.

use std::sync::Arc;

use common::protocol::DataSource;
use crate::memory::ExecutionResourceLimits;
use crate::memory::QueryMemoryTracker;
use crate::spill::{LocalSpillStorageFactory, SpillStorageFactory};

mod result;
pub use result::{TaskMetrics, TaskResult};

mod resources;
pub use resources::{
    QueryExecutionGuard, QueryExecutionResources, QueryExecutionTelemetry, QueryProgress,
    QueryStatus, QueryTelemetrySnapshot,
};

mod builder;
pub use builder::ExecutorBuilder;
mod pipeline_provider;
mod task_pipeline;
pub mod checkpoint;
mod task_executor;
pub use task_executor::TaskExecutor;
mod default_task_executor;
mod execution;
mod executor_config;
pub mod filter;
pub(crate) mod join_utils;
pub(crate) use crate::operators::source::scan::split_scan_by_file;

/// Default task executor backed by the resumable pipeline runtime.
pub struct DefaultTaskExecutor {
    builder: Arc<dyn ExecutorBuilder>,
    resource_limits: ExecutionResourceLimits,
    spill_storage_factory: Arc<dyn SpillStorageFactory>,
}

#[cfg(test)]
mod tests;
