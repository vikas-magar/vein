use super::{SpillReader, cursor::{Phase, SortSpillMergeCursor}};
use crate::operators::transform::sort::spill_cursor::{
    SpillMergeCursor, compare_spill_rows, view_from_spill_batch,
};
use crate::operators::transform::sort::RowRef;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::OperatorStep;
use arrow::ipc::reader::FileReader;
use common::{Result, VeinError};

impl SortSpillMergeCursor {
    pub(in crate::operators::transform::sort) fn step(&mut self) -> Result<OperatorStep<()>> {
        self.tracker.check_cancelled()?;
        if self.finish_after_output {
            self.phase = Phase::Finished;
            self.finish_after_output = false;
        }
        match self.phase {
            Phase::Initialize => self.initialize_step(),
            Phase::Merge => self.merge_step(),
            Phase::Finished => Ok(OperatorStep::Finished),
        }
    }

    fn initialize_step(&mut self) -> Result<OperatorStep<()>> {
        if self.opening.is_none() {
            if let Some(run) = self.runs.get(self.next_run) {
                self.opening = Some(FileReader::try_new(run.open()?, None).map_err(|error| {
                    VeinError::internal(format!("read sort spill run: {error}"))
                })?);
            } else {
                self.phase = Phase::Merge;
            }
            return Ok(OperatorStep::Runnable);
        }
        let batch = self.read_opening_batch()?;
        match batch {
            None => {
                self.opening = None;
                self.next_run += 1;
            }
            Some(batch) => {
                let view = crate::pipeline::arrow_adapter::from_record_batch(batch)?;
                if !view.is_empty() {
                    self.validate_schema(&view)?;
                    let reader = self.opening.take().ok_or_else(|| {
                        VeinError::internal("sort spill reader disappeared during initialization")
                    })?;
                    self.add_run(reader, view)?;
                    self.next_run += 1;
                }
            }
        }
        Ok(OperatorStep::Runnable)
    }

    fn read_opening_batch(&mut self) -> Result<Option<arrow::record_batch::RecordBatch>> {
        self.opening.as_mut()
            .ok_or_else(|| VeinError::internal("sort spill reader is missing"))?
            .next()
            .transpose()
            .map_err(|error| VeinError::internal(format!("decode sort spill batch: {error}")))
    }

    fn add_run(&mut self, reader: SpillReader, batch: DataChunkView) -> Result<()> {
        let snapshot = self.snapshots.len();
        self.snapshots.push(view_from_spill_batch(batch, &self.tracker)?);
        let run = self.cursors.len();
        self.cursors.push(SpillMergeCursor {
            reader,
            view: self.snapshots[snapshot].clone(),
            row: 0,
            snapshot,
        });
        self.push_head(run, 0)
    }

    fn push_head(&mut self, run: usize, row: usize) -> Result<()> {
        let key = RowRef { chunk: run, row };
        let mut compare = |left: &RowRef, right: &RowRef| {
            compare_spill_rows(&mut self.ordering, &self.cursors, *left, *right)
        };
        self.heap.push(key, (0, 0), (run, row), &mut compare)
    }

    fn validate_schema(&mut self, view: &DataChunkView) -> Result<()> {
        if self.output_columns > view.num_columns() {
            return Err(VeinError::planning("ORDER output width exceeds the spill input schema", None));
        }
        let types = (0..view.num_columns())
            .map(|column| view.column_data_type(column).map(Clone::clone))
            .collect::<Result<Vec<_>>>()?;
        for key_column in &self.sort_columns {
            let column = usize::try_from(*key_column).map_err(|_| {
                VeinError::planning(format!("ORDER BY column {key_column} is outside the spill schema"), None)
            })?;
            if column >= types.len() {
                return Err(VeinError::planning(
                    format!("ORDER BY column {key_column} is outside the spill schema"), None,
                ));
            }
        }
        if let Some(expected) = &self.schema {
            if expected != &types {
                return Err(VeinError::internal("sort spill run schema changed during merge"));
            }
        } else {
            self.schema = Some(types);
        }
        Ok(())
    }

    fn merge_step(&mut self) -> Result<OperatorStep<()>> {
        if let Some(run) = self.pending_run {
            self.read_next_run_batch(run)?;
            return Ok(OperatorStep::Runnable);
        }
        let mut work = 0;
        while work < self.config.work_quantum().get() {
            self.tracker.check_cancelled()?;
            let next = {
                let mut compare = |left: &RowRef, right: &RowRef| {
                    compare_spill_rows(&mut self.ordering, &self.cursors, *left, *right)
                };
                self.heap.pop(&mut compare)?
            };
            let Some((run, row)) = next else {
                return self.finish_merge();
            };
            let (snapshot, next_row, row_count) = {
                let cursor = self.cursors.get_mut(run)
                    .ok_or_else(|| VeinError::internal("sort merge cursor is missing"))?;
                cursor.row += 1;
                (cursor.snapshot, cursor.row, cursor.view.num_rows())
            };
            self.rows.push((snapshot, row));
            if next_row < row_count {
                self.push_head(run, next_row)?;
            } else {
                self.pending_run = Some(run);
            }
            work += 1;
            if self.rows.len() == self.config.output_batch_rows().get() {
                return self.emit_output().map(OperatorStep::Output);
            }
            if self.pending_run.is_some() {
                return Ok(OperatorStep::Runnable);
            }
        }
        Ok(OperatorStep::Runnable)
    }

    fn read_next_run_batch(&mut self, run: usize) -> Result<()> {
        let batch = self.cursors.get_mut(run)
            .ok_or_else(|| VeinError::internal("sort merge run cursor is missing"))?
            .reader.next().transpose()
            .map_err(|error| VeinError::internal(format!("decode sort spill batch: {error}")))?;
        match batch {
            None => self.pending_run = None,
            Some(batch) => {
                let batch = crate::pipeline::arrow_adapter::from_record_batch(batch)?;
                if batch.is_empty() { return Ok(()); }
                self.validate_schema(&batch)?;
                self.ordering.clear_cache();
                let cursor = &mut self.cursors[run];
                cursor.view = view_from_spill_batch(batch, &self.tracker)?;
                cursor.row = 0;
                cursor.snapshot = self.snapshots.len();
                self.snapshots.push(cursor.view.clone());
                self.pending_run = None;
                self.push_head(run, 0)?;
            }
        }
        Ok(())
    }
}
