use super::super::SortPipelineState;
use super::super::input::SortInput;
use super::support::*;
use crate::memory::QueryMemoryTracker;
use crate::operators::transform::sort::top_n_heap::{BoundedTopN, TopNChange};
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{Handoff, InputEvent, OperatorInputPort};
use arrow::array::{Array, ArrayRef, Int64Array};
use common::cancellation::CancellationToken;
use common::protocol::pipeline_graph::PipelinePhase;
use std::sync::Arc;

#[test]
fn top_n_applies_offset_and_count_with_bounded_output() {
    let (_, output) = execute(
        plan(0, false), Some(limit(2, 3)),
        vec![view(vec![Some(8), Some(1), Some(5), Some(2)]), view(vec![Some(4), Some(3), Some(7)])],
        config(2, 2),
    ).expect("resumable top-n");
    let values = output.iter().flat_map(read_ints).collect::<Vec<_>>();
    assert_eq!(values, vec![Some(3), Some(4), Some(5)]);
    assert!(output.iter().all(|batch| batch.num_rows() <= 2));
}

#[test]
fn zero_limit_finishes_without_comparing_or_emitting_rows() {
    let (_, output) = execute(
        plan(99, false), Some(limit(0, 0)),
        vec![view(vec![Some(4), Some(2), Some(3)])],
        config(1, 1),
    ).expect("zero limit must not evaluate sort keys");
    assert!(output.is_empty());
}

#[test]
fn top_n_output_keeps_selected_source_array_buffers() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(4), Some(1), Some(3), Some(2)]));
    let input = crate::pipeline::test_support::dense_view(vec![Arc::clone(&values)]);
    let (_, output) = execute(
        plan(0, false), Some(limit(1, 2)), vec![input], config(2, 2),
    ).expect("resumable top-n");
    let actual = output.iter().flat_map(read_ints).collect::<Vec<_>>();
    assert_eq!(actual, vec![Some(2), Some(3)]);
    for batch in output {
        for row in 0..batch.num_rows() {
            assert!(Arc::ptr_eq(batch.resolve(0, row).unwrap().unwrap().0, &values));
        }
    }
}

#[test]
fn bounded_top_n_rejects_or_replaces_candidates_without_exceeding_capacity() {
    let mut heap = BoundedTopN::new(2);
    let mut compare = |left: &i64, right: &i64| Ok::<_, common::VeinError>(left.cmp(right));
    assert!(matches!(heap.offer(3, &mut compare).unwrap(), TopNChange::Inserted));
    assert!(matches!(heap.offer(2, &mut compare).unwrap(), TopNChange::Inserted));
    assert!(matches!(heap.offer(4, &mut compare).unwrap(), TopNChange::Rejected));
    assert!(matches!(heap.offer(1, &mut compare).unwrap(), TopNChange::Replaced(3)));
    assert_eq!(heap.entries.len(), 2);
    assert_eq!(*heap.peek().unwrap(), 2);
}

#[test]
fn parallel_local_top_n_bounds_each_worker_before_global_merge() {
    let tracker = QueryMemoryTracker::unlimited(CancellationToken::new());
    let state = SortPipelineState::new(
        plan(0, false), None, Some(limit(2, 3)), tracker.clone(), config(2, 2), metadata(1),
    ).expect("sort state");
    let port = OperatorInputPort::new(0);
    let phase = PipelinePhase::Sink(port);
    let mut local_counts = Vec::new();
    let source_arrays: [ArrayRef; 2] = [
        Arc::new(Int64Array::from((0..10).map(Some).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((10..20).map(Some).collect::<Vec<_>>())),
    ];

    for source in &source_arrays {
        let mut sink = state.create_stage(phase).expect("worker sort sink");
        let input = crate::pipeline::test_support::dense_view(vec![Arc::clone(source)]);
        assert!(matches!(sink.push_input(port, InputEvent::Batch(input)).unwrap(), Handoff::Accepted));
        drive_sink(sink.as_mut(), false).expect("drive local input");
        assert!(matches!(sink.push_input(port, InputEvent::EndOfInput).unwrap(), Handoff::Accepted));
        drive_sink(sink.as_mut(), true).expect("finish local Top-N");
        let local = sink.take_local_state().unwrap().downcast::<SortInput>()
            .ok().expect("sort local state");
        local_counts.push(local.views.iter().map(|view| view.num_rows()).sum::<usize>());
        state.combine_stage(phase, local).expect("combine worker candidates");
    }

    let mut source = state.create_stage(PipelinePhase::Source).expect("global sort source");
    let mut output = Vec::new();
    loop {
        match source.step().expect("advance global Top-N") {
            crate::pipeline::resumable::OperatorStep::Output(batch) => {
                output.push(batch);
                source.acknowledge_output().expect("acknowledge output");
            }
            crate::pipeline::resumable::OperatorStep::Runnable => {}
            crate::pipeline::resumable::OperatorStep::Finished => break,
            _ => panic!("global sort source requested unavailable input"),
        }
    }

    assert_eq!(local_counts, vec![5, 5]);
    assert_eq!(output.iter().flat_map(read_ints).collect::<Vec<_>>(), vec![Some(2), Some(3), Some(4)]);
    for batch in output {
        for row in 0..batch.num_rows() {
            let (array, _) = batch.resolve(0, row).unwrap().unwrap();
            assert!(Arc::ptr_eq(array, &source_arrays[0]));
        }
    }
    drop(source);
    assert_eq!(tracker.used(), 0, "Top-N releases all query reservations after drain");
}

#[test]
fn local_top_n_reservation_failure_keeps_the_global_fallback() {
    let values: ArrayRef = Arc::new(Int64Array::from((0..10).map(Some).collect::<Vec<_>>()));
    let budget = values.get_array_memory_size()
        + SortInput::workspace_bytes(10, 1).unwrap()
        + SortInput::workspace_bytes(2, 1).unwrap() - 1;
    let tracker = QueryMemoryTracker::new(budget, CancellationToken::new());
    let state = SortPipelineState::new(
        plan(0, false), None, Some(limit(0, 2)), tracker.clone(), config(2, 2), metadata(1),
    ).expect("sort state");
    let port = OperatorInputPort::new(0);
    let phase = PipelinePhase::Sink(port);
    let mut sink = state.create_stage(phase).expect("worker sort sink");
    let input = crate::pipeline::test_support::dense_view(vec![Arc::clone(&values)]);
    assert!(matches!(sink.push_input(port, InputEvent::Batch(input)).unwrap(), Handoff::Accepted));
    drive_sink(sink.as_mut(), false).expect("drive input");
    assert!(matches!(sink.push_input(port, InputEvent::EndOfInput).unwrap(), Handoff::Accepted));
    drive_sink(sink.as_mut(), true).expect("fallback after reservation rejection");
    let local = sink.take_local_state().unwrap().downcast::<SortInput>()
        .ok().expect("sort local state");
    assert_eq!(local.views.iter().map(|view| view.num_rows()).sum::<usize>(), 10);
    state.combine_stage(phase, local).expect("combine original input");

    let mut source = state.create_stage(PipelinePhase::Source).expect("global Top-N source");
    let mut output = Vec::new();
    loop {
        match source.step().expect("advance global Top-N") {
            crate::pipeline::resumable::OperatorStep::Output(batch) => {
                output.push(batch);
                source.acknowledge_output().expect("acknowledge output");
            }
            crate::pipeline::resumable::OperatorStep::Runnable => {}
            crate::pipeline::resumable::OperatorStep::Finished => break,
            _ => panic!("global sort source requested unavailable input"),
        }
    }
    assert_eq!(output.iter().flat_map(read_ints).collect::<Vec<_>>(), vec![Some(0), Some(1)]);
    drop(output);
    drop(source);
    assert_eq!(tracker.used(), 0, "fallback releases all query reservations after drain");
}
