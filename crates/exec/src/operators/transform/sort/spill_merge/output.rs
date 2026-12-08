use super::cursor::{Phase, SortSpillMergeCursor};
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::OperatorStep;
use common::Result;

impl SortSpillMergeCursor {
    pub(super) fn finish_merge(&mut self) -> Result<OperatorStep<()>> {
        if self.rows.is_empty() {
            self.phase = Phase::Finished;
            Ok(OperatorStep::Finished)
        } else {
            self.finish_after_output = true;
            self.emit_output().map(OperatorStep::Output)
        }
    }

    pub(super) fn emit_output(&mut self) -> Result<DataChunkView> {
        let inputs = self.snapshots.iter().collect::<Vec<_>>();
        let output = DataChunkView::compose_rows(&inputs, &self.rows, self.output_columns)?;
        self.rows.clear();
        self.snapshots.clear();
        for cursor in &mut self.cursors {
            if cursor.row < cursor.view.num_rows() {
                cursor.snapshot = self.snapshots.len();
                self.snapshots.push(cursor.view.clone());
            }
        }
        Ok(output)
    }

}
