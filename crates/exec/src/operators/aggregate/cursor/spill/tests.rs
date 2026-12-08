use super::*;
use std::num::NonZeroUsize;

fn aggregate_plan() -> AggregatePlan {
    AggregatePlan {
        groups: 1,
        estimated_groups: None,
        grouping_sets: None,
        emit_empty_group_on_empty_input: true,
        aggs: vec![AggOpCode::Count],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Int64, VeinDataType::Int64],
    }
}

fn spill_group(keys: &ArrayRef, row: usize) -> AggregateIntermediateGroup {
    AggregateIntermediateGroup {
        hash: u64::try_from(row).expect("row fits hash"),
        grouping_set_id: 0,
        keys: vec![Some(
            AggregateGroupKeyRef::from_array(Arc::clone(keys), row).expect("valid test key"),
        )],
        aggregate_states: vec![
            crate::operators::aggregate::intermediate::test_support::count_state(1)
                .expect("encode count state"),
        ],
    }
}

fn create_spill_run(
    layout: &AggregateSpillSchema,
    tracker: &QueryMemoryTracker,
    keys: &ArrayRef,
    rows: usize,
) -> SpillRun {
    let mut pending = tracker.spill_manager().create_run().expect("create run");
    let output = layout
        .write_run(
            pending.writer().expect("run writer"),
            (0..rows).map(|row| spill_group(keys, row)),
        )
        .expect("write spill rows");
    pending.commit(output).expect("commit spill run")
}

#[test]
fn spill_merge_suspends_at_group_quantum_and_emits_every_group_once() {
    let tracker = QueryMemoryTracker::new(16 * 1024, common::cancellation::CancellationToken::new());
    let plan = aggregate_plan();
    let sink = AggregateSink::with_memory_tracker(plan, tracker.clone()).expect("create sink");
    let layout = AggregateSpillSchema::try_new(vec![VeinDataType::Int64], vec![vec![0]])
        .expect("create spill schema");
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8));
    let run = create_spill_run(&layout, &tracker, &keys, 8);
    let config = AggregateSpillExecutionConfig::new(NonZeroUsize::new(1).expect("quantum"));
    let mut cursor = SpillCursor::with_config(
        &sink,
        vec![run],
        NonZeroUsize::new(3).expect("output batch size"),
        config,
    )
        .expect("create spill cursor");

    let mut merged = 0;
    let mut output_rows = 0;
    loop {
        match cursor.step().expect("advance spill cursor") {
            OperatorStep::Output(batch) => output_rows += batch.num_rows(),
            OperatorStep::Finished => break,
            OperatorStep::Runnable => {}
            _ => panic!("spill cursor requested external input"),
        }
        let step_groups = cursor.last_step_group_count();
        assert!(step_groups <= 1, "merge step exceeded its group quantum");
        merged += step_groups;
    }

    assert_eq!(merged, 8, "each input group is merged exactly once");
    assert_eq!(output_rows, 8, "all groups reach the output cursor");
    drop(cursor);
    assert_eq!(tracker.used(), 0, "merge reservations release with the cursor");
    assert_eq!(tracker.spill_bytes_used(), 0, "the consumed run is released");
}

#[test]
fn canceled_spill_merge_releases_batch_reservations_and_owned_run() {
    let cancellation = common::cancellation::CancellationToken::new();
    let tracker = QueryMemoryTracker::new(16 * 1024, cancellation.clone());
    let sink = AggregateSink::with_memory_tracker(aggregate_plan(), tracker.clone())
        .expect("create sink");
    let layout = AggregateSpillSchema::try_new(vec![VeinDataType::Int64], vec![vec![0]])
        .expect("create spill schema");
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4));
    let run = create_spill_run(&layout, &tracker, &keys, 4);
    let config = AggregateSpillExecutionConfig::new(NonZeroUsize::new(1).expect("quantum"));
    let mut cursor = SpillCursor::with_config(
        &sink,
        vec![run],
        NonZeroUsize::new(2).expect("output batch size"),
        config,
    )
        .expect("create spill cursor");
    while cursor.last_step_group_count() == 0 {
        cursor.step().expect("advance to first merge step");
    }

    cancellation.cancel();
    assert!(matches!(cursor.step(), Err(VeinError::Cancelled)));
    drop(cursor);
    assert_eq!(tracker.used(), 0, "decoded spill leases release on cancellation");
    assert_eq!(tracker.spill_bytes_used(), 0, "owned run releases on cancellation");
}
