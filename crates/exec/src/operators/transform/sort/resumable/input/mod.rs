//! Ownership transferred from sort workers to the ordered output phase.

use crate::memory::{MemoryReservation, QueryMemoryTracker};
use crate::operators::transform::sort::RowRef;
use crate::pipeline::{DataChunkView, view::ViewMemoryLease};
use crate::spill::SpillRun;
use arrow::datatypes::{Field, Schema, SchemaRef};
use common::{Result, VeinError};
use std::{mem::size_of, sync::Arc};

pub(super) struct SortInput {
    pub(super) views: Vec<DataChunkView>,
    pub(super) runs: Vec<SpillRun>,
    pub(super) workspace: MemoryReservation,
    pub(super) schema: Option<SchemaRef>,
}

impl SortInput {
    pub(super) fn new(tracker: &QueryMemoryTracker) -> Result<Self> {
        Ok(Self {
            views: Vec::new(),
            runs: Vec::new(),
            schema: None,
            workspace: tracker.reserve(0, "sort retained workspace")?,
        })
    }

    pub(super) fn account(view: &mut DataChunkView, tracker: &QueryMemoryTracker) -> Result<()> {
        view.account_source_arrays(tracker.identity(), |identity, bytes| {
            let lease: Arc<dyn ViewMemoryLease> = tracker
                .lease_retained_array(identity, bytes, "sort retained arrays")?;
            Ok(lease)
        })
    }

    pub(super) fn retain(&mut self, view: &DataChunkView) -> Result<()> {
        let bytes = Self::workspace_bytes(view.num_rows(), 1)?;
        self.workspace.grow(bytes, "sort retained workspace")?;
        self.views.push(view.clone());
        Ok(())
    }

    pub(super) fn retain_reserved(&mut self, view: DataChunkView) -> Result<()> {
        self.validate_schema(&view)?;
        self.views.push(view);
        Ok(())
    }

    pub(super) fn workspace_bytes(rows: usize, views: usize) -> Result<usize> {
        rows.checked_mul(size_of::<RowRef>() * 2)
            .and_then(|bytes| bytes.checked_add(views.checked_mul(
                size_of::<Option<DataChunkView>>() + size_of::<usize>(),
            )?))
            .ok_or_else(|| VeinError::internal("sort retained workspace overflow"))
    }

    pub(super) fn required_workspace_bytes(&self) -> Result<usize> {
        let rows = self.views.iter().try_fold(0usize, |total, view| {
            total.checked_add(view.num_rows())
                .ok_or_else(|| VeinError::internal("sort retained row count overflow"))
        })?;
        Self::workspace_bytes(rows, self.views.len())
    }

    pub(super) fn combine(&mut self, other: Self) -> Result<()> {
        if let Some(schema) = other.schema {
            if self.schema.as_ref().is_some_and(|expected| expected != &schema) {
                return Err(VeinError::internal("sort worker schemas differ"));
            }
            self.schema = Some(schema);
        }
        self.workspace.absorb(other.workspace)?;
        self.views.extend(other.views);
        self.runs.extend(other.runs);
        Ok(())
    }

    pub(super) fn release_workspace(&mut self) {
        self.workspace.shrink(self.workspace.bytes());
    }

    pub(super) fn validate_schema(&mut self, view: &DataChunkView) -> Result<()> {
        if let Some(schema) = &self.schema {
            if schema.fields().len() != view.num_columns() {
                return Err(VeinError::internal("sort input width changed"));
            }
            for (column, field) in schema.fields().iter().enumerate() {
                if field.data_type() != view.column_data_type(column)? {
                    return Err(VeinError::internal("sort input type changed"));
                }
            }
        } else {
            let fields = (0..view.num_columns()).map(|column| {
                Ok(Field::new(format!("column_{column}"), view.column_data_type(column)?.clone(), true))
            }).collect::<Result<Vec<_>>>()?;
            self.schema = Some(Arc::new(Schema::new(fields)));
        }
        Ok(())
    }
}
