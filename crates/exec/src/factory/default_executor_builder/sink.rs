use super::DefaultExecutorBuilder;
use crate::operators::sink::{DiscardSink, ResumableSinkKernel, WriteSink};
use common::protocol::DataSink;
use common::{Result, VeinError};
use std::sync::Arc;

impl DefaultExecutorBuilder {
    pub(super) fn build_resumable_sink_kernel(
        &self,
        sink: &DataSink,
    ) -> Result<Box<dyn ResumableSinkKernel>> {
        match sink {
            DataSink::Discard => Ok(Box::new(DiscardSink::new())),
            DataSink::Storage(target) => {
                let storage = self.storage.as_ref()
                    .ok_or_else(|| VeinError::internal("WRITE requires a configured table storage backend"))?;
                Ok(Box::new(WriteSink::new(target.clone(), Arc::clone(storage))?))
            }
            DataSink::Client { .. } => Err(VeinError::planning(
                "client output uses the bounded result pipeline", None,
            )),
        }
    }
}
