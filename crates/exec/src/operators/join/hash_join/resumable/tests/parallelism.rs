use super::*;
use crate::pipeline::resumable::ParallelismCapability;
use crate::pipeline::resumable::executable::PipelineOperatorState;

fn state(kind: JoinKind, tracker: QueryMemoryTracker) -> common::Result<JoinPipelineState> {
    let plan = plan(kind, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None);
    JoinPipelineState::new(plan.clone(), metadata(&plan)?, tracker, None)
}

#[test]
fn only_unlimited_inner_and_left_build_and_probe_allow_worker_local_execution() {
    let build = PipelinePhase::Sink(OperatorInputPort::new(1));
    let phase = PipelinePhase::Transform(OperatorInputPort::new(0));
    let unlimited = QueryMemoryTracker::unlimited(CancellationToken::new());
    for kind in [JoinKind::Inner, JoinKind::Left] {
        let state = state(kind, unlimited.clone()).unwrap();
        assert_eq!(state.capabilities(build).unwrap().parallelism,
                   ParallelismCapability::CombineLocalState);
        assert_eq!(state.capabilities(phase).unwrap().parallelism,
                   ParallelismCapability::CombineLocalState);
    }
    let full = state(JoinKind::Full, unlimited).unwrap();
    assert_eq!(full.capabilities(build).unwrap().parallelism,
               ParallelismCapability::SerialWithCombine);
    assert_eq!(full.capabilities(phase).unwrap().parallelism, ParallelismCapability::Serial);
    let bounded = QueryMemoryTracker::new(usize::MAX - 1, CancellationToken::new());
    let bounded = state(JoinKind::Left, bounded).unwrap();
    assert_eq!(bounded.capabilities(build).unwrap().parallelism,
               ParallelismCapability::SerialWithCombine);
    assert_eq!(bounded.capabilities(phase).unwrap().parallelism, ParallelismCapability::Serial);
}

#[test]
fn parallel_build_workers_merge_duplicate_keys_and_keep_payload_buffers() -> common::Result<()> {
    let join_plan = plan(JoinKind::Inner, false,
                         vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None);
    let state = JoinPipelineState::new(
        join_plan.clone(), metadata(&join_plan)?,
        QueryMemoryTracker::unlimited(CancellationToken::new()), None,
    )?;
    let payloads = [
        Arc::new(Int64Array::from(vec![Some(10)])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(11)])) as ArrayRef,
    ];
    let build_phase = PipelinePhase::Sink(OperatorInputPort::new(1));
    for payload in &payloads {
        let build = crate::pipeline::test_support::dense_view(vec![
            Arc::new(Int64Array::from(vec![Some(7)])) as ArrayRef,
            Arc::clone(payload),
        ]);
        let mut stage = state.create_stage(build_phase)?;
        stage.push_input(OperatorInputPort::new(1), InputEvent::Batch(build))?;
        drive_until_blocked(stage.as_mut(), &mut Vec::new())?;
        stage.push_input(OperatorInputPort::new(1), InputEvent::EndOfInput)?;
        drive_to_finish(stage.as_mut(), &mut Vec::new())?;
        state.combine_stage(build_phase, stage.take_local_state()?)?;
    }

    let probe = run_probe(
        &state,
        state.create_stage(PipelinePhase::Transform(OperatorInputPort::new(0)))?,
        view(&[Some(7)], &[Some(70)]),
    )?;
    let mut pairs = output_pairs(&probe);
    pairs.sort_unstable();
    assert_eq!(pairs, vec![(Some(70), Some(10)), (Some(70), Some(11))]);
    let observed = probe.iter().flat_map(|batch| (0..batch.num_rows()).map(|row| {
        batch.resolve(1, row).expect("build payload is present").expect("non-null payload").0
    })).collect::<Vec<_>>();
    assert!(observed.iter().any(|source| Arc::ptr_eq(source, &payloads[0])));
    assert!(observed.iter().any(|source| Arc::ptr_eq(source, &payloads[1])));
    Ok(())
}

#[test]
fn parallel_left_probe_workers_share_build_and_fork_residual_state() -> common::Result<()> {
    let (residual_plan, residual_processor) = super::residual::residual(5);
    let join_plan = plan(
        JoinKind::Left,
        false,
        vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
        Some(residual_plan),
    );
    let tracker = QueryMemoryTracker::unlimited(CancellationToken::new());
    let metadata = metadata(&join_plan)?;
    let state = JoinPipelineState::new(join_plan, metadata, tracker, Some(residual_processor))?;
    publish_build(&state, view(&[Some(1), Some(1), Some(3)], &[Some(2), Some(9), Some(4)]))?;

    let phase = PipelinePhase::Transform(OperatorInputPort::new(0));
    let first = state.create_stage(phase)?;
    let second = state.create_stage(phase)?;
    let mut pairs = Vec::new();
    pairs.extend(output_pairs(&run_probe(&state, first, view(&[Some(1), Some(2)], &[Some(70), Some(80)]))?));
    pairs.extend(output_pairs(&run_probe(&state, second, view(&[Some(3), Some(4)], &[Some(90), Some(100)]))?));
    pairs.sort_unstable();

    assert_eq!(pairs, vec![
        (Some(70), Some(2)), (Some(80), None),
        (Some(90), Some(4)), (Some(100), None),
    ]);
    Ok(())
}

fn publish_build(state: &JoinPipelineState, input: DataChunkView) -> common::Result<()> {
    let phase = PipelinePhase::Sink(OperatorInputPort::new(1));
    let mut stage = state.create_stage(phase)?;
    stage.push_input(OperatorInputPort::new(1), InputEvent::Batch(input))?;
    drive_until_blocked(stage.as_mut(), &mut Vec::new())?;
    stage.push_input(OperatorInputPort::new(1), InputEvent::EndOfInput)?;
    drive_to_finish(stage.as_mut(), &mut Vec::new())?;
    state.combine_stage(phase, stage.take_local_state()?)
}

fn run_probe(
    state: &JoinPipelineState,
    mut stage: Box<dyn ErasedResumableOperator>,
    input: DataChunkView,
) -> common::Result<Vec<DataChunkView>> {
    let phase = PipelinePhase::Transform(OperatorInputPort::new(0));
    let mut output = Vec::new();
    stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(input))?;
    drive_until_blocked(stage.as_mut(), &mut output)?;
    stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput)?;
    drive_to_finish(stage.as_mut(), &mut output)?;
    state.combine_stage(phase, stage.take_local_state()?)?;
    Ok(output)
}
