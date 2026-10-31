use super::super::{ResumableSinkKernel, SinkCompletion, SinkPipelineState};
use crate::operators::sink::DiscardSink;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    Handoff, InputEvent, OperatorInputPort, OperatorRole, OperatorStep,
};
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{Schema, SchemaRef};
use common::Result;
use common::arrow::SelectionVector;
use common::protocol::extension::{
    OperatorChild, OperatorMetadata, OperatorNodeId,
};
use common::protocol::pipeline_graph::PipelinePhase;
use std::sync::{Arc, Mutex};

struct RecordingKernel {
    rows: u64,
    views: Arc<Mutex<Vec<DataChunkView>>>,
    finishes: Arc<Mutex<usize>>,
}

impl ResumableSinkKernel for RecordingKernel {
    fn push_view(&mut self, view: &DataChunkView) -> Result<()> {
        self.rows += view.num_rows() as u64;
        self.views.lock().unwrap().push(view.clone());
        Ok(())
    }

    fn finish(&mut self) -> Result<SinkCompletion> {
        *self.finishes.lock().unwrap() += 1;
        Ok(SinkCompletion { rows: self.rows, write_receipt: None })
    }
}

fn metadata(schema: SchemaRef) -> Arc<OperatorMetadata> {
    Arc::new(OperatorMetadata::new(
        OperatorNodeId::new(2),
        OperatorRole::Sink,
        vec![OperatorChild { node: OperatorNodeId::new(1), schema }],
        None,
    ).unwrap())
}

#[test]
fn resumable_sink_retains_view_and_publishes_completion_after_eof_once() {
    let views = Arc::new(Mutex::new(Vec::new()));
    let finishes = Arc::new(Mutex::new(0));
    let state = SinkPipelineState::new(
        RecordingKernel { rows: 0, views: Arc::clone(&views), finishes: Arc::clone(&finishes) },
        metadata(Arc::new(Schema::empty())),
    ).unwrap();
    let phase = PipelinePhase::Sink(OperatorInputPort::new(0));
    assert_eq!(
        state.capabilities(phase).unwrap().parallelism,
        crate::pipeline::resumable::ParallelismCapability::SerialWithCombine,
        "the executor must publish the serial sink completion"
    );
    let mut stage = state.create_stage(phase).unwrap();
    assert!(matches!(stage.step().unwrap(), OperatorStep::NeedsInput));

    let source: ArrayRef = Arc::new(Int64Array::from(vec![5, 9, 12]));
    let view = DataChunkView::from_arrays(
        vec![Arc::clone(&source)], source.len(), SelectionVector::new_sparse(vec![2, 0]),
    ).unwrap();
    assert!(matches!(stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view)), Ok(Handoff::Accepted)));
    assert!(state.completion().unwrap().is_none());
    assert_eq!(*finishes.lock().unwrap(), 0);
    assert!(matches!(stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput), Ok(Handoff::Accepted)));
    assert!(stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput).is_err());
    assert!(matches!(stage.step().unwrap(), OperatorStep::Finished));

    let recorded = views.lock().unwrap();
    let (array, row) = recorded[0].resolve(0, 0).unwrap().unwrap();
    assert!(Arc::ptr_eq(array, &source));
    assert_eq!(row, 2);
    drop(recorded);
    state.combine_stage(phase, stage.take_local_state().unwrap()).unwrap();
    assert_eq!(state.completion().unwrap().unwrap().rows, 2);
    assert_eq!(*finishes.lock().unwrap(), 1);
    assert!(stage.step().is_err());
}

#[test]
fn discard_sink_counts_zero_column_rows_without_materializing_payloads() {
    let state = SinkPipelineState::new(
        DiscardSink::new(),
        metadata(Arc::new(Schema::empty())),
    ).unwrap();
    let phase = PipelinePhase::Sink(OperatorInputPort::new(0));
    let mut stage = state.create_stage(phase).unwrap();
    let view = DataChunkView::from_arrays(vec![], 4, SelectionVector::new_dense(4)).unwrap();
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(view)).unwrap();
    stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput).unwrap();
    assert!(matches!(stage.step().unwrap(), OperatorStep::Finished));
    state.combine_stage(phase, stage.take_local_state().unwrap()).unwrap();
    let completion = state.completion().unwrap().unwrap();
    assert_eq!(completion.rows, 4);
    assert!(completion.write_receipt.is_none());
}

#[test]
fn unsupported_sink_phase_is_rejected() {
    let state = SinkPipelineState::new(
        DiscardSink::new(),
        metadata(Arc::new(Schema::empty())),
    ).unwrap();
    assert!(state.capabilities(PipelinePhase::Finalize).is_err());
}
