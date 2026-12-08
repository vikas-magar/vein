use std::collections::HashMap;
use std::sync::Arc;

use crate::pipeline::DataChunkView;
use arrow::array::{ArrayRef, UInt64Array};
use common::arrow::SelectionVector;
use common::{Result, VeinError};

pub(super) struct CompactionReport {
    pub shared_columns: usize,
    pub gathered_columns: usize,
    pub gathered_output_buffer_bytes: usize,
}

/// Detaches only active rows when a view would retain more backing data than its budget.
pub(super) fn compact(view: &DataChunkView) -> Result<(DataChunkView, CompactionReport)> {
    let indices = UInt64Array::from_iter_values(0..view.num_rows() as u64);
    let mut arrays = Vec::with_capacity(view.num_columns());
    let mut shared_copies = HashMap::<usize, ArrayRef>::new();
    let mut report = CompactionReport {
        shared_columns: 0,
        gathered_columns: 0,
        gathered_output_buffer_bytes: 0,
    };

    for column in 0..view.num_columns() {
        let (mut array, column_report) = view.materialize_column_with_report(column)?;
        report.shared_columns += column_report.shared_columns;
        report.gathered_columns += column_report.gathered_columns;
        report.gathered_output_buffer_bytes = report
            .gathered_output_buffer_bytes
            .saturating_add(column_report.gathered_output_buffer_bytes);
        if column_report.shared_columns > 0 {
            report.shared_columns -= 1;
            report.gathered_columns += 1;
            let identity = Arc::as_ptr(&array) as *const () as usize;
            array = match shared_copies.get(&identity) {
                Some(copy) => Arc::clone(copy),
                None => {
                    let copy = arrow::compute::take(array.as_ref(), &indices, None)
                        .map_err(|error| VeinError::internal(format!("compact result column: {error}")))?;
                    report.gathered_output_buffer_bytes = report
                        .gathered_output_buffer_bytes
                        .saturating_add(copy.get_buffer_memory_size());
                    shared_copies.insert(identity, Arc::clone(&copy));
                    copy
                }
            };
        }
        arrays.push(array);
    }

    let compact = DataChunkView::from_arrays(
        arrays,
        view.num_rows(),
        SelectionVector::new_dense(view.num_rows()),
    )?;
    let compact = match view.schema() {
        Some(schema) => compact.with_schema(Arc::clone(schema))?,
        None => compact,
    };
    Ok((compact, report))
}
