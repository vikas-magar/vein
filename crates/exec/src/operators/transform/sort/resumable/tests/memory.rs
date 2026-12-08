use super::support::*;
use crate::memory::QueryMemoryTracker;
use crate::operators::transform::sort::RowRef;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    Handoff, InputEvent, OperatorInputPort, OperatorStep,
};
use arrow::array::{Array, ArrayRef, Int64Array};
use common::cancellation::CancellationToken;
use common::protocol::pipeline_graph::PipelinePhase;
use std::mem::size_of;
use std::sync::Arc;
use super::super::SortPipelineState;

#[test]
fn shared_source_arrays_are_accounted_once_across_worker_views() {
    let tracker = QueryMemoryTracker::new(1 << 20, CancellationToken::new());
    let state = SortPipelineState::new(
        plan(0, false), None, None, tracker.clone(), config(2, 2), metadata(1),
    ).expect("sort state");
    let port = OperatorInputPort::new(0);
    let phase = PipelinePhase::Sink(port);
    let mut sink = state.create_stage(phase).expect("sort sink");
    let source: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(1)]));
    let source_bytes = source.get_array_memory_size();

    for _ in 0..2 {
        let input = crate::pipeline::test_support::dense_view(vec![Arc::clone(&source)]);
        assert!(matches!(sink.push_input(port, InputEvent::Batch(input)), Ok(Handoff::Accepted)));
        assert!(matches!(sink.step(), Ok(OperatorStep::Runnable)));
        assert!(matches!(sink.step(), Ok(OperatorStep::Runnable)));
    }
    assert!(matches!(sink.push_input(port, InputEvent::EndOfInput), Ok(Handoff::Accepted)));
    assert!(matches!(sink.step(), Ok(OperatorStep::Finished)));
    state.combine_stage(phase, sink.take_local_state().expect("local sort state"))
        .expect("combine retained input");

    let per_view = 2 * size_of::<RowRef>() * 2
        + size_of::<Option<DataChunkView>>() + size_of::<usize>();
    assert_eq!(tracker.used(), source_bytes + 2 * per_view);
    drop(sink);
    drop(state);
    assert_eq!(tracker.used(), 0, "query close releases views and reservations");
}
