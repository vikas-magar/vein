use super::support::*;
use crate::memory::{ExecutionResourceLimits, QueryMemoryTracker};
use crate::pipeline::resumable::{ErasedResumableOperator, Handoff, InputEvent,
    OperatorInputPort, OperatorStep};
use crate::pipeline::resumable::executable::PipelineOperatorState;
use common::cancellation::CancellationToken;
use common::protocol::{LimitSpec, pipeline_graph::PipelinePhase};
use super::super::SortPipelineState;

mod cleanup;

fn state(tracker: QueryMemoryTracker, limit: Option<LimitSpec>) -> SortPipelineState {
    SortPipelineState::new(plan(0, true), None, limit, tracker, config(16, 8), metadata(1)).unwrap()
}

fn drive_sink(sink: &mut dyn ErasedResumableOperator, finishing: bool) {
    for _ in 0..1_000_000 {
        match sink.step().expect("advance sort input") {
            OperatorStep::Runnable => {}
            OperatorStep::NeedsInput if !finishing => return,
            OperatorStep::Finished if finishing => return,
            _ => panic!("unexpected sort input transition"),
        }
    }
    panic!("sort input did not make progress");
}

fn feed(state: &SortPipelineState, batches: usize, base: i64) -> Vec<Option<i64>> {
    feed_with_run_count(state, batches, base).0
}

fn feed_with_run_count(
    state: &SortPipelineState,
    batches: usize,
    base: i64,
) -> (Vec<Option<i64>>, usize) {
    let port = OperatorInputPort::new(0);
    let phase = PipelinePhase::Sink(port);
    let mut sink = state.create_stage(phase).unwrap();
    let mut expected = Vec::new();
    for batch in 0..batches {
        let values = (0..64).map(|row| {
            let value = base + (batch * 64 + row) as i64;
            (value % 17 != 0).then_some(value % 113)
        }).rev().collect::<Vec<_>>();
        expected.extend(values.iter().copied());
        assert!(matches!(sink.push_input(port, InputEvent::Batch(view(values))).unwrap(), Handoff::Accepted));
        drive_sink(sink.as_mut(), false);
    }
    assert!(matches!(sink.push_input(port, InputEvent::EndOfInput).unwrap(), Handoff::Accepted));
    drive_sink(sink.as_mut(), true);
    let local = sink.take_local_state().unwrap()
        .downcast::<super::super::input::SortInput>()
        .unwrap_or_else(|_| panic!("sort sink returned the wrong local state"));
    let run_count = local.runs.len();
    state.combine_stage(phase, local).unwrap();
    (expected, run_count)
}

fn drain(state: &SortPipelineState) -> Vec<Option<i64>> {
    let mut source = state.create_stage(PipelinePhase::Source).unwrap();
    let mut values = Vec::new();
    for _ in 0..2_000_000 {
        match source.step().expect("advance external sort") {
            OperatorStep::Runnable => {}
            OperatorStep::Output(output) => {
                assert!(output.num_rows() <= 8);
                values.extend(read_ints(&output));
                drop(output);
                source.acknowledge_output().unwrap();
            }
            OperatorStep::Finished => return values,
            _ => panic!("unexpected sort output transition"),
        }
    }
    panic!("sort output did not make progress");
}

fn tracker(cancel: CancellationToken) -> QueryMemoryTracker {
    tracker_with_limit(128 * 1024, cancel)
}

fn tracker_with_limit(memory_bytes: usize, cancel: CancellationToken) -> QueryMemoryTracker {
    QueryMemoryTracker::with_resource_limits(
        ExecutionResourceLimits::new(memory_bytes, 32 * 1024 * 1024), cancel,
    )
}

#[test]
fn production_sort_merges_spilled_and_retained_worker_inputs_under_the_original_budget() {
    let tracker = tracker(CancellationToken::new());
    let state = state(tracker.clone(), None);
    let mut expected = feed(&state, 120, 0);
    assert!(tracker.spill_bytes_used() > 0, "finite input must exercise disk spilling");
    expected.extend(feed(&state, 1, 10_000));
    expected.sort();
    assert_eq!(drain(&state), expected);
    assert!(tracker.peak() <= tracker.limit());
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn external_sort_applies_offset_and_count_after_global_ordering() {
    let tracker = tracker(CancellationToken::new());
    let state = state(tracker.clone(), Some(limit(500, 13)));
    let mut expected = feed(&state, 120, 0);
    assert!(tracker.spill_bytes_used() > 0);
    expected.sort();
    assert_eq!(drain(&state), expected[500..513]);
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn production_external_sort_merges_more_runs_than_the_default_fan_in() {
    let tracker = tracker_with_limit(16 * 1024, CancellationToken::new());
    let state = state(tracker.clone(), None);
    let (mut expected, runs) = feed_with_run_count(&state, 120, 20_000);
    assert!(runs > 32, "test must exercise multiple merge passes, got {runs} runs");
    expected.sort();

    assert_eq!(drain(&state), expected);
    assert!(tracker.peak() <= tracker.limit());
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}
