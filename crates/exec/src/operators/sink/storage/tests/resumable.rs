use super::*;
use crate::operators::sink::resumable::SinkPipelineState;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    Handoff, InputEvent, OperatorInputPort, OperatorRole, OperatorStep,
};
use arrow::datatypes::SchemaRef;
use common::protocol::extension::{OperatorChild, OperatorMetadata, OperatorNodeId};
use common::protocol::pipeline_graph::PipelinePhase;
use std::sync::atomic::Ordering;

fn metadata(schema: SchemaRef) -> Arc<OperatorMetadata> {
    Arc::new(OperatorMetadata::new(
        OperatorNodeId::new(2),
        OperatorRole::Sink,
        vec![OperatorChild { node: OperatorNodeId::new(1), schema }],
        None,
    ).unwrap())
}

fn transaction(counters: Arc<TransactionCounters>, fail_write: bool, fail_commit: bool) -> RecordingTransaction {
    RecordingTransaction {
        views: Arc::new(Mutex::new(Vec::new())),
        report: MaterializationReport::default(),
        rows: 0,
        counters,
        fail_write,
        fail_commit,
    }
}

fn start(sink: WriteSink, schema: SchemaRef) -> (SinkPipelineState<WriteSink>, PipelinePhase) {
    let state = SinkPipelineState::new(sink, metadata(schema)).unwrap();
    let phase = PipelinePhase::Sink(OperatorInputPort::new(0));
    (state, phase)
}

#[test]
fn write_receipt_is_visible_only_after_eof_commit_and_commit_is_once() {
    let counters = Arc::new(TransactionCounters::default());
    let source: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    let sink = write_sink(false, Some(Box::new(transaction(Arc::clone(&counters), false, false))));
    let (state, phase) = start(sink, Arc::clone(&schema));
    let mut stage = state.create_stage(phase).unwrap();
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view(
        &source, SelectionVector::new_sparse(vec![2, 0]),
    ))).unwrap();

    assert_eq!(counters.commits.load(Ordering::Relaxed), 0);
    assert!(state.completion().unwrap().is_none());
    assert!(matches!(stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput), Ok(Handoff::Accepted)));
    assert!(matches!(stage.step().unwrap(), OperatorStep::Finished));
    state.combine_stage(phase, stage.take_local_state().unwrap()).unwrap();

    let completion = state.completion().unwrap().unwrap();
    assert_eq!(completion.rows, 2);
    assert_eq!(completion.write_receipt.unwrap().row_count, 2);
    assert_eq!(counters.writes.load(Ordering::Relaxed), 1);
    assert_eq!(counters.commits.load(Ordering::Relaxed), 1);
    assert_eq!(counters.drops.load(Ordering::Relaxed), 1);
}

#[test]
fn failed_write_drops_the_transaction_without_publishing_a_receipt() {
    let counters = Arc::new(TransactionCounters::default());
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    let sink = write_sink(false, Some(Box::new(transaction(Arc::clone(&counters), true, false))));
    let (state, phase) = start(sink, schema);
    let mut stage = state.create_stage(phase).unwrap();
    let source: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let result = stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view(
        &source, SelectionVector::new_dense(1),
    )));

    assert!(result.is_err());
    assert!(stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view(
        &source, SelectionVector::new_dense(1),
    ))).is_err());
    assert_eq!(counters.writes.load(Ordering::Relaxed), 1);
    assert_eq!(counters.commits.load(Ordering::Relaxed), 0);
    assert_eq!(counters.drops.load(Ordering::Relaxed), 1);
    assert!(state.completion().unwrap().is_none());
}

#[test]
fn failed_commit_is_terminal_and_is_never_retried() {
    let counters = Arc::new(TransactionCounters::default());
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    let sink = write_sink(false, Some(Box::new(transaction(Arc::clone(&counters), false, true))));
    let (state, phase) = start(sink, schema);
    let mut stage = state.create_stage(phase).unwrap();
    stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput).unwrap();

    assert!(stage.step().is_err());
    assert!(stage.step().is_err());
    assert_eq!(counters.commits.load(Ordering::Relaxed), 1);
    assert_eq!(counters.drops.load(Ordering::Relaxed), 1);
    assert!(state.completion().unwrap().is_none());
}

#[test]
fn dropping_an_unfinished_write_aborts_the_pending_transaction() {
    let counters = Arc::new(TransactionCounters::default());
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    let sink = write_sink(false, Some(Box::new(transaction(Arc::clone(&counters), false, false))));
    let (state, phase) = start(sink, schema);
    let mut stage = state.create_stage(phase).unwrap();
    let source: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view(
        &source, SelectionVector::new_dense(1),
    ))).unwrap();

    drop(stage);
    drop(state);
    assert_eq!(counters.commits.load(Ordering::Relaxed), 0);
    assert_eq!(counters.drops.load(Ordering::Relaxed), 1);
}
