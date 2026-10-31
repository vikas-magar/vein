//! Implementation of the runtime task-executor contract for the default engine.

use async_trait::async_trait;
use common::Result;
use common::cancellation::CancellationToken;
use common::protocol::ExecuteTask;
use std::sync::Arc;
use crate::pipeline::DataChunkView;

use crate::runtime::checkpoint::CheckpointTaskResult;

use super::{DefaultTaskExecutor, QueryExecutionResources, TaskExecutor, TaskResult};

mod checkpoint;

#[async_trait]
impl TaskExecutor for DefaultTaskExecutor {
    fn create_query_resources(
        &self,
        task: &ExecuteTask,
        cancel: CancellationToken,
    ) -> common::Result<Arc<QueryExecutionResources>> {
        let spill_storage = self.spill_storage_factory.create_for_query()?;
        Ok(Arc::new(QueryExecutionResources::new(
            task,
            self.resource_limits,
            cancel,
            spill_storage,
        )?))
    }

    async fn execute(&self, task: &ExecuteTask, cancel: CancellationToken) -> Result<TaskResult> {
        let resources = self.create_query_resources(task, cancel)?;
        super::execution::execute(self, task, resources, super::execution::OutputDelivery::Collect).await
    }

    async fn execute_with_resources(
        &self,
        task: &ExecuteTask,
        resources: Arc<QueryExecutionResources>,
    ) -> Result<TaskResult> {
        super::execution::execute(self, task, resources, super::execution::OutputDelivery::Collect).await
    }

    async fn execute_to_checkpoint(
        &self,
        task: &ExecuteTask,
        cancel: CancellationToken,
    ) -> Result<CheckpointTaskResult> {
        let resources = self.create_query_resources(task, cancel)?;
        self.execute_to_checkpoint_with_resources(task, resources)
            .await
    }

    async fn execute_to_checkpoint_with_resources(
        &self,
        task: &ExecuteTask,
        resources: Arc<QueryExecutionResources>,
    ) -> Result<CheckpointTaskResult> {
        checkpoint::execute(self, task, resources).await
    }

    async fn execute_streaming(
        &self,
        task: &ExecuteTask,
        cancel: CancellationToken,
        output: flume::Sender<DataChunkView>,
    ) -> Result<TaskResult> {
        let resources = self.create_query_resources(task, cancel)?;
        super::execution::execute(self, task, resources, super::execution::OutputDelivery::Stream(output)).await
    }

    async fn execute_streaming_with_resources(
        &self,
        task: &ExecuteTask,
        output: flume::Sender<DataChunkView>,
        resources: Arc<QueryExecutionResources>,
    ) -> Result<TaskResult> {
        super::execution::execute(self, task, resources, super::execution::OutputDelivery::Stream(output)).await
    }
}
