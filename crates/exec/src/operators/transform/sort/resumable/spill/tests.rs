use super::*;
use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::FileReader;
use common::cancellation::CancellationToken;
use common::protocol::SortKey;
use std::num::NonZeroUsize;
use std::sync::Arc;

fn writer(tracker: QueryMemoryTracker) -> SortRunWriter {
    let input = crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from(vec![Some(3), None, Some(1), Some(1)])),
    ]);
    SortRunWriter::new(
        SortPlan {
            keys: vec![SortKey { column: 0, ascending: true, nulls_first: true }],
            limit: None,
        },
        vec![input],
        Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, true)])),
        tracker,
        SortExecutionConfig::new(NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(2).unwrap()),
    ).expect("create bounded run writer")
}

#[test]
fn sorted_run_yields_and_preserves_nulls_duplicates_schema_and_batch_bound() {
    let tracker = QueryMemoryTracker::unlimited(CancellationToken::new());
    let mut writer = writer(tracker.clone());
    let mut turns = 0;
    let run = loop {
        turns += 1;
        match writer.step().expect("advance writer") {
            RunWriteStep::Runnable => {}
            RunWriteStep::Finished(run) => break run,
        }
    };
    assert!(turns > 4, "ordering must suspend between bounded quanta");
    assert!(writer.step().is_err(), "a run must be published exactly once");
    let reader = FileReader::try_new(run.open().expect("open run"), None).unwrap();
    assert_eq!(reader.schema().field(0).name(), "value");
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.expect("decode sorted batch");
        assert!(batch.num_rows() <= 2);
        let array = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        values.extend((0..array.len()).map(|row| array.is_valid(row).then(|| array.value(row))));
    }
    assert_eq!(values, vec![None, Some(1), Some(1), Some(3)]);
    assert!(tracker.spill_bytes_used() > 0);
    drop(run);
    drop(writer);
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn cancelling_an_unpublished_run_releases_disk_and_ordering_reservations() {
    let cancel = CancellationToken::new();
    let tracker = QueryMemoryTracker::unlimited(cancel.clone());
    let mut writer = writer(tracker.clone());
    assert!(matches!(writer.step().unwrap(), RunWriteStep::Runnable));
    cancel.cancel();
    assert!(writer.step().is_err());
    drop(writer);
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn dropping_a_partially_encoded_run_never_leaks_disk_bytes() {
    let tracker = QueryMemoryTracker::unlimited(CancellationToken::new());
    let mut writer = writer(tracker.clone());
    while writer.take_report().gathered_columns == 0 {
        assert!(matches!(writer.step().unwrap(), RunWriteStep::Runnable));
    }
    assert!(tracker.spill_bytes_used() > 0);
    drop(writer);
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}
