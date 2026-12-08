use crate::operators::source::scan::cursor::ScanCursor;
use crate::pipeline::{DataChunkView, Source};
use common::Result;

#[cfg(test)]
mod tests;

/// An in-memory data source over a single reference-backed view.
pub struct MemorySource {
    view: Option<DataChunkView>,
}

impl MemorySource {
    /// Create a memory source from a view without changing its row mapping.
    pub fn new(view: DataChunkView) -> Self {
        Self { view: Some(view) }
    }
}

impl Source for MemorySource {
    fn into_cursor(mut self: Box<Self>) -> Result<ScanCursor<'static>> {
        let views = self.view.take().into_iter().map(Ok);
        Ok(Box::pin(futures::stream::iter(views)))
    }

}
