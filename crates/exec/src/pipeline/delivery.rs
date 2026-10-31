//! One delivery boundary for synchronous consumers and asynchronous pipelines.
use super::DataChunkView;
#[cfg(test)]
use super::PipelineNode;
use common::Result;

/// Receives a batch, retaining its Arrow owners until delivery completes.
#[async_trait::async_trait]
pub trait BatchConsumer: Send {
    /// Completes when the consumer has accepted ownership of the batch.
    async fn consume(&mut self, batch: DataChunkView) -> Result<()>;
}

/// Test adapter for legacy operator regressions; production uses resumable stages.
#[cfg(test)]
pub struct PipelineConsumer<'a>(pub &'a mut dyn PipelineNode);

#[cfg(test)]
#[async_trait::async_trait]
impl BatchConsumer for PipelineConsumer<'_> {
    async fn consume(&mut self, batch: DataChunkView) -> Result<()> {
        self.0.push(batch).await
    }
}

#[async_trait::async_trait]
impl<F> BatchConsumer for F
where
    F: FnMut(DataChunkView) -> Result<()> + Send,
{
    async fn consume(&mut self, batch: DataChunkView) -> Result<()> {
        self(batch)
    }
}
