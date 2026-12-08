use super::{ResumableSinkKernel, SinkCompletion};
use crate::operators::sink::{DiscardSink, WriteSink};
use crate::pipeline::DataChunkView;
use common::Result;

impl ResumableSinkKernel for DiscardSink {
    fn push_view(&mut self, view: &DataChunkView) -> Result<()> {
        self.observe_view(view)
    }

    fn finish(&mut self) -> Result<SinkCompletion> {
        self.finish_discard();
        Ok(SinkCompletion {
            rows: self.row_count(),
            write_receipt: None,
        })
    }
}

impl ResumableSinkKernel for WriteSink {
    fn push_view(&mut self, view: &DataChunkView) -> Result<()> {
        self.write_view_sync(view)
    }

    fn finish(&mut self) -> Result<SinkCompletion> {
        self.finish_write_sync()?;
        Ok(SinkCompletion {
            rows: self.row_count(),
            write_receipt: self.write_receipt().cloned(),
        })
    }
}
