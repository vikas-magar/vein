use common::Result;
use error::VeinError;

use super::JoinPartitionCursor;
use super::batch::PartitionBatch;
use crate::operators::join::spill::{
    JoinSpillRun, open_reader, retain_view_arrays, select_rows, spill_error,
};

impl JoinPartitionCursor {
    /// Routes a bounded row quantum; returns children exactly once after commit.
    pub(crate) fn step(&mut self) -> Result<Option<[Option<JoinSpillRun>; 2]>> {
        if self.failed {
            return Err(VeinError::internal(
                "join partition cursor previously failed",
            ));
        }
        #[cfg(test)]
        {
            self.rows_processed_last_step = 0;
        }
        let result = self.step_inner();
        if result.is_err() {
            self.failed = true;
            self.release_partial_outputs();
        }
        result
    }

    fn step_inner(&mut self) -> Result<Option<[Option<JoinSpillRun>; 2]>> {
        self.tracker.check_cancelled()?;
        if self.finished {
            return Err(VeinError::internal(
                "join partition cursor already finished",
            ));
        }
        if self.batch.is_some() {
            self.route_batch_step()?;
            return Ok(None);
        }
        if self.reader.is_none() {
            if let Some(run) = self.runs.get(self.run_index) {
                self.reader = Some(
                    open_reader(run).map_err(|error| spill_error("read join IPC run", error))?,
                );
                return Ok(None);
            }
            return self.finish_output_step();
        }
        self.read_batch_step()
    }

    fn read_batch_step(&mut self) -> Result<Option<[Option<JoinSpillRun>; 2]>> {
        let Some(batch) = self.reader.as_mut().and_then(Iterator::next) else {
            self.reader = None;
            self.run_index += 1;
            return Ok(None);
        };
        let batch = batch.map_err(|error| spill_error("decode join IPC batch", error))?;
        let view = crate::pipeline::arrow_adapter::from_record_batch(batch)?;
        let view = retain_view_arrays(view, &self.tracker, "join spill partition arrays")?;
        self.batch = Some(PartitionBatch::new(view, &self.schema)?);
        Ok(None)
    }

    fn route_batch_step(&mut self) -> Result<()> {
        let batch = self
            .batch
            .as_mut()
            .ok_or_else(|| VeinError::internal("join partition batch is missing"))?;
        let workspace = self
            .workspace
            .as_mut()
            .ok_or_else(|| VeinError::internal("join partition workspace is missing"))?;
        workspace.clear();
        let start = batch.next_row;
        let end = start
            .saturating_add(workspace.row_limit)
            .min(batch.view.num_rows());
        let bit_mask = 1_u64 << self.bit;
        for row in start..end {
            if batch.hashes().value(row) & bit_mask == 0 {
                workspace.zero_rows.push(row);
            } else {
                workspace.one_rows.push(row);
            }
        }
        if !workspace.zero_rows.is_empty() {
            let view = select_rows(&batch.view, &workspace.zero_rows, &self.schema)?;
            self.writers[0]
                .as_mut()
                .ok_or_else(|| VeinError::internal("zero partition writer is missing"))?
                .write_view(&view)?;
        }
        if !workspace.one_rows.is_empty() {
            let view = select_rows(&batch.view, &workspace.one_rows, &self.schema)?;
            self.writers[1]
                .as_mut()
                .ok_or_else(|| VeinError::internal("one partition writer is missing"))?
                .write_view(&view)?;
        }
        batch.next_row = end;
        #[cfg(test)]
        {
            self.rows_processed_last_step = end - start;
        }
        if end == batch.view.num_rows() {
            self.batch = None;
        }
        Ok(())
    }

    fn finish_output_step(&mut self) -> Result<Option<[Option<JoinSpillRun>; 2]>> {
        if self.finish_side < self.writers.len() {
            let side = self.finish_side;
            let writer = self.writers[side]
                .take()
                .ok_or_else(|| VeinError::internal("join partition writer is missing"))?;
            let run = writer.finish()?;
            if run.rows > 0 {
                self.children[side] = Some(run);
            }
            self.finish_side += 1;
            return Ok(None);
        }
        self.finished = true;
        self.reader = None;
        self.batch = None;
        self.workspace = None;
        self.runs.clear();
        Ok(Some(std::mem::take(&mut self.children)))
    }

    fn release_partial_outputs(&mut self) {
        self.reader = None;
        self.batch = None;
        self.workspace = None;
        self.writers = [None, None];
        self.children = [None, None];
        self.runs.clear();
    }
}
