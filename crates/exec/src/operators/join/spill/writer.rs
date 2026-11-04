use std::sync::Arc;

use arrow::array::{ArrayRef, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use common::Result;
use common::arrow::SelectionVector;
use error::VeinError;

use super::super::hash_table::{HashTable, JoinKeys};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use crate::spill::{IpcRunWriter, PendingSpillRun, SpillRun, SpillWriteHandle};

#[path = "writer/batch.rs"]
mod batch;
use batch::SpillViewBatch;

const HASH_FIELD: &str = "__vein_join_hash";

/// Stable typed layout shared by the build and probe spill runs of a join.
#[derive(Clone)]
pub(crate) struct JoinSpillSchema {
    payload: SchemaRef,
    run: SchemaRef,
}

impl JoinSpillSchema {
    pub(crate) fn new(types: &[DataType]) -> Self {
        let payload = Arc::new(Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(index, data_type)| {
                    Field::new(format!("column_{index}"), data_type.clone(), true)
                })
                .collect::<Vec<_>>(),
        ));
        let mut fields = payload.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Field::new(HASH_FIELD, DataType::UInt64, false).into());
        Self {
            payload,
            run: Arc::new(Schema::new(fields)),
        }
    }

    pub(crate) fn payload_schema(&self) -> &SchemaRef {
        &self.payload
    }

    pub(super) fn run_schema(&self) -> &SchemaRef {
        &self.run
    }

    pub(super) fn payload_columns(&self) -> usize {
        self.payload.fields().len()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct JoinSpillRun {
    pub(crate) run: SpillRun,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
}

/// Incrementally writes one side of a join to a single IPC run.
pub(crate) struct JoinSpillWriter {
    pending: PendingSpillRun,
    writer: IpcRunWriter<SpillWriteHandle>,
    schema: JoinSpillSchema,
    tracker: QueryMemoryTracker,
    batch: SpillViewBatch,
    rows: u64,
    has_null_keys: bool,
}

impl JoinSpillWriter {
    pub(crate) fn new(tracker: QueryMemoryTracker, schema: JoinSpillSchema) -> Result<Self> {
        tracker.check_cancelled()?;
        let mut pending = tracker.spill_manager().create_run()?;
        let output = pending.writer()?;
        let writer = IpcRunWriter::new(output, schema.run_schema(), "create join IPC writer")?;
        Ok(Self {
            pending,
            writer,
            schema,
            tracker,
            batch: SpillViewBatch::new(),
            rows: 0,
            has_null_keys: false,
        })
    }

    pub(crate) fn push(&mut self, view: &DataChunkView, keys: &JoinKeys) -> Result<()> {
        self.tracker.check_cancelled()?;
        if view.is_empty() {
            return Ok(());
        }
        if view.num_columns() != self.schema.payload_columns() {
            return Err(VeinError::planning(
                format!(
                    "join spill input has {} columns, expected {}",
                    view.num_columns(),
                    self.schema.payload_columns()
                ),
                None,
            ));
        }

        let compacted = view.compact_active_rows()?;
        let (hashes, has_null_keys) = HashTable::hashes_and_nulls_for_view(&compacted, keys)?;
        self.has_null_keys |= has_null_keys;
        let mut projection = (0..compacted.num_columns())
            .map(Some)
            .collect::<Vec<_>>();
        projection.push(None);
        let run_view = compacted.project_with_arrays(
            &projection,
            vec![Arc::new(UInt64Array::from(hashes)) as ArrayRef],
            SelectionVector::new_dense(compacted.num_rows()),
        )?;
        self.write_view(&run_view)
    }

    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    pub(crate) fn has_null_keys(&self) -> bool {
        self.has_null_keys
    }

    pub(super) fn write_view(&mut self, view: &DataChunkView) -> Result<()> {
        self.tracker.check_cancelled()?;
        let mut offset = 0;
        while offset < view.num_rows() {
            self.tracker.check_cancelled()?;
            let target = self.batch.target_rows(&self.tracker, view.num_columns());
            let remaining = target.saturating_sub(self.batch.rows()).max(1);
            let bounded = super::JoinSpillExecutionConfig::default()
                .rows_per_batch(view, &self.tracker)?;
            let count = remaining.min(bounded).min(view.num_rows() - offset);
            let window = view.slice_rows(offset, count)?;
            match self.batch.push(window, &self.tracker) {
                Ok(()) => {
                    self.rows = self.rows.saturating_add(count as u64);
                    offset += count;
                }
                Err(error @ VeinError::ResourceExhausted { .. }) if !self.batch.is_empty() => {
                    self.flush_batch()?;
                    let _ = error;
                }
                Err(VeinError::ResourceExhausted { .. }) => {
                    let window = view.slice_rows(offset, count)?;
                    self.writer.write_view(&window, "write join IPC batch")?;
                    self.rows = self.rows.saturating_add(count as u64);
                    offset += count;
                }
                Err(error) => return Err(error),
            }
            if self.batch.rows() >= self.batch.target_rows(&self.tracker, view.num_columns()) {
                self.flush_batch()?;
            }
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<()> {
        if let Some((view, reservation)) = self.batch.take()? {
            self.writer.write_view(&view, "write join IPC batch")?;
            drop(reservation);
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<JoinSpillRun> {
        self.tracker.check_cancelled()?;
        self.flush_batch()?;
        let output = self.writer.finish("finish join IPC run")?;
        let run = self.pending.commit(output)?;
        Ok(JoinSpillRun {
            rows: self.rows,
            bytes: run.bytes(),
            run,
        })
    }
}
