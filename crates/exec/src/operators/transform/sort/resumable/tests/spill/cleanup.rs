use super::*;

#[test]
fn dropping_a_partially_consumed_external_sort_releases_runs_but_preserves_returned_views() {
    let tracker = tracker(CancellationToken::new());
    let state = state(tracker.clone(), None);
    feed(&state, 120, 0);
    let mut source = state.create_stage(PipelinePhase::Source).unwrap();
    let output = loop {
        match source.step().expect("advance external sort") {
            OperatorStep::Output(view) => break view,
            OperatorStep::Runnable => {}
            _ => panic!("expected sorted output"),
        }
    };
    let expected = read_ints(&output);
    drop(source);
    drop(state);
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(read_ints(&output), expected);
    assert!(tracker.used() > 0, "returned view owns its decoded arrays");
    drop(output);
    assert_eq!(tracker.used(), 0);
}

#[test]
fn cancelling_external_sort_releases_every_worker_run_on_drop() {
    let cancel = CancellationToken::new();
    let tracker = tracker(cancel.clone());
    let state = state(tracker.clone(), None);
    feed(&state, 120, 0);
    let mut source = state.create_stage(PipelinePhase::Source).unwrap();
    cancel.cancel();
    assert!(source.step().is_err());
    drop(source);
    drop(state);
    assert_eq!(tracker.spill_bytes_used(), 0);
    assert_eq!(tracker.used(), 0);
}
