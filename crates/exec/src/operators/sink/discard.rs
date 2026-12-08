//! Discard sink for benchmarking and development.

use crate::pipeline::DataChunkView;
use common::Result;
use tracing::info;

/// A simple sink that discards all data.
/// Useful for benchmarking, testing, or development.
pub struct DiscardSink {
    rows_seen: u64,
}

impl DiscardSink {
    /// Create a new [`DiscardSink`].
    pub fn new() -> Self {
        Self { rows_seen: 0 }
    }

    pub(crate) fn observe_view(&mut self, view: &DataChunkView) -> Result<()> {
        let rows = u64::try_from(view.num_rows())
            .map_err(|_| common::VeinError::internal("discard row count exceeds u64"))?;
        self.rows_seen = self.rows_seen.checked_add(rows)
            .ok_or_else(|| common::VeinError::internal("discard row count overflow"))?;
        Ok(())
    }

    pub(crate) fn finish_discard(&self) {
        info!("DiscardSink finished, discarded {} total rows", self.rows_seen);
    }

    pub(crate) fn row_count(&self) -> u64 {
        self.rows_seen
    }
}

impl Default for DiscardSink {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::DataChunkView;
    use common::arrow::SelectionVector;

    #[test]
    fn discard_counts_chunk_and_view_rows_without_materialization() {
        let mut sink = DiscardSink::new();
        sink.observe_view(&DataChunkView::from_arrays(
            vec![],
            2,
            SelectionVector::new_dense(2),
        ).unwrap()).unwrap();
        sink.observe_view(&DataChunkView::from_arrays(
            vec![],
            3,
            SelectionVector::new_dense(3),
        ).unwrap()).unwrap();
        assert_eq!(sink.row_count(), 5);
    }

    #[test]
    fn discard_row_count_overflow_is_reported_without_wrapping() {
        let mut sink = DiscardSink::new();
        sink.rows_seen = u64::MAX;
        let view = DataChunkView::from_arrays(
            vec![],
            1,
            SelectionVector::new_dense(1),
        )
            .unwrap();

        assert!(sink.observe_view(&view).is_err());
        assert_eq!(sink.row_count(), u64::MAX);
    }
}
