use super::*;
use crate::memory::QueryMemoryTracker;
use crate::pipeline::resumable::{OperatorChild, OperatorNodeId};
use crate::pipeline::resumable::result::{result_buffer, FetchResult, OutputOrder, ResultBufferConfig};
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use std::num::NonZeroUsize;

fn sink(schema: arrow::datatypes::SchemaRef) -> (Box<dyn ErasedResumableOperator>, crate::pipeline::resumable::result::ResultConsumer) {
    let capacity = NonZeroUsize::new(4096).unwrap();
    let tracker = QueryMemoryTracker::unlimited(common::cancellation::CancellationToken::new());
    let (consumer, mut producers) = result_buffer(
        ResultBufferConfig { capacity_bytes: capacity, max_batch_bytes: capacity, order: OutputOrder::Unordered },
        NonZeroUsize::MIN, tracker,
    ).unwrap();
    let metadata = Arc::new(OperatorMetadata::new(
        OperatorNodeId::new(0), OperatorRole::Sink,
        vec![OperatorChild { node: OperatorNodeId::new(1), schema: Arc::clone(&schema) }],
        None,
    ).unwrap());
    let state = ResultPipelineState::new(producers.pop().unwrap(), metadata).unwrap();
    let phase = PipelinePhase::Sink(OperatorInputPort::new(0));
    let mut stage = state.create_stage(phase).unwrap();
    assert!(matches!(stage.step().unwrap(), OperatorStep::NeedsInput));
    (stage, consumer)
}

#[test]
fn canonical_result_sink_attaches_schema_without_copying_values() {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    let (mut stage, mut consumer) = sink(Arc::clone(&schema));
    let array: ArrayRef = Arc::new(Int64Array::from(vec![7, 9]));
    let view = crate::pipeline::DataChunkView::from_arrays(
        vec![Arc::clone(&array)], 2, common::arrow::SelectionVector::new_dense(2),
    ).unwrap();
    assert!(view.schema().is_none());
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view)).unwrap();
    let FetchResult::Batch(batch) = consumer.try_fetch().unwrap() else {
        panic!("result sink must publish its accepted input");
    };
    assert_eq!(batch.view().schema(), Some(&schema));
    let (actual, row) = batch.view().resolve(0, 0).unwrap().unwrap();
    assert!(Arc::ptr_eq(actual, &array));
    assert_eq!(row, 0);
}

fn selected(array: ArrayRef, rows: Vec<u32>) -> crate::pipeline::DataChunkView {
    crate::pipeline::DataChunkView::from_arrays(
        vec![Arc::clone(&array)], array.len(), common::arrow::SelectionVector::new_sparse(rows),
    ).unwrap()
}

#[test]
fn result_sink_preserves_sparse_rows_and_source_identity() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let (mut stage, mut consumer) = sink(schema);
    let source: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(selected(Arc::clone(&source), vec![2, 0]))).unwrap();
    let FetchResult::Batch(batch) = consumer.try_fetch().unwrap() else { panic!("published batch"); };
    assert_eq!(batch.view().num_rows(), 2);
    for (position, expected) in [(0, 2), (1, 0)] {
        let (array, row) = batch.view().resolve(0, position).unwrap().unwrap();
        assert!(Arc::ptr_eq(array, &source));
        assert_eq!(row, expected);
    }
}

#[test]
fn result_sink_validates_selected_nulls_and_rejects_type_drift() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let source: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(20)]));
    let (mut valid, mut consumer) = sink(Arc::clone(&schema));
    valid.push_input(OperatorInputPort::new(0), InputEvent::Batch(selected(Arc::clone(&source), vec![1]))).unwrap();
    assert!(matches!(consumer.try_fetch().unwrap(), FetchResult::Batch(_)));
    let (mut invalid, _) = sink(schema);
    assert!(invalid.push_input(OperatorInputPort::new(0), InputEvent::Batch(selected(Arc::clone(&source), vec![0]))).is_err());
    let wrong = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
    let (mut invalid, _) = sink(wrong);
    assert!(invalid.push_input(OperatorInputPort::new(0), InputEvent::Batch(selected(source, vec![1]))).is_err());
}

#[test]
fn result_sink_preserves_zero_column_cardinality() {
    let (mut stage, mut consumer) = sink(Arc::new(Schema::empty()));
    let view = crate::pipeline::DataChunkView::from_arrays(
        vec![], 3, common::arrow::SelectionVector::new_dense(3),
    ).unwrap();
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view)).unwrap();
    let FetchResult::Batch(batch) = consumer.try_fetch().unwrap() else { panic!("published batch"); };
    assert_eq!(batch.view().num_rows(), 3);
    assert_eq!(batch.view().num_columns(), 0);
    assert!(batch.view().schema().unwrap().fields().is_empty());
}
