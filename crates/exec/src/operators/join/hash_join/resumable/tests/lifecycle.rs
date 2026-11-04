use super::*;

#[test]
fn inner_join_resumes_large_duplicate_chain_without_losing_multiplicity() {
    let count = 2_049;
    let keys = vec![Some(7); count];
    let build_values = (0..count).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let output = execute(
        plan(JoinKind::Inner, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&keys, &build_values),
        vec![view(&[Some(7)], &[Some(700)])],
        None,
    ).expect("resumable inner join");

    let mut pairs = output_pairs(&output);
    pairs.sort_unstable();
    let expected = (0..count).map(|row| (Some(700), Some(row as i64))).collect::<Vec<_>>();
    assert_eq!(pairs, expected);
}

#[test]
fn full_join_emits_unmatched_probe_and_build_rows_once() {
    let output = execute(
        plan(JoinKind::Full, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&[Some(1), Some(3)], &[Some(10), Some(30)]),
        vec![view(&[Some(1), Some(2)], &[Some(100), Some(200)])],
        None,
    ).expect("resumable full join");

    let mut pairs = output_pairs(&output);
    pairs.sort_unstable();
    assert_eq!(pairs, vec![(None, Some(30)), (Some(100), Some(10)), (Some(200), None)]);
}

#[test]
fn right_join_emits_each_unmatched_build_row() {
    let output = execute(
        plan(JoinKind::Right, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&[Some(1), Some(3)], &[Some(10), Some(30)]),
        vec![view(&[Some(1)], &[Some(100)])],
        None,
    ).expect("resumable right join");

    let mut pairs = output_pairs(&output);
    pairs.sort_unstable();
    assert_eq!(pairs, vec![(None, Some(30)), (Some(100), Some(10))]);
}

#[test]
fn cross_join_emits_cartesian_product() {
    let output = execute(
        plan(JoinKind::Cross, true, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&[Some(9), Some(8)], &[Some(10), Some(20)]),
        vec![view(&[Some(4), Some(5)], &[Some(40), Some(50)])],
        None,
    ).expect("resumable cross join");

    let mut pairs = output_pairs(&output);
    pairs.sort_unstable();
    assert_eq!(pairs, vec![
        (Some(40), Some(10)), (Some(40), Some(20)),
        (Some(50), Some(10)), (Some(50), Some(20)),
    ]);
}

#[test]
fn single_join_errors_on_a_second_accepted_match() {
    let result = execute(
        plan(JoinKind::Single, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&[Some(7), Some(7)], &[Some(10), Some(11)]),
        vec![view(&[Some(7)], &[Some(70)])],
        None,
    );
    assert!(result.is_err(), "single join must reject multiple matches");
}

#[test]
fn single_join_null_extends_a_probe_without_a_match() {
    let output = execute(
        plan(
            JoinKind::Single,
            false,
            vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
            None,
        ),
        view(&[Some(1)], &[Some(10)]),
        vec![view(&[Some(2)], &[Some(20)])],
        None,
    )
        .expect("single join with no match");

    assert_eq!(output_pairs(&output), vec![(Some(20), None)]);
}

#[test]
fn full_join_preserves_cardinality_for_zero_column_output() {
    let output = execute(
        plan(JoinKind::Full, false, Vec::new(), None),
        view(&[Some(1), Some(1), Some(3)], &[Some(10), Some(11), Some(30)]),
        vec![view(&[Some(1), Some(2)], &[Some(100), Some(200)])],
        None,
    )
        .expect("full join with zero output columns");

    assert_eq!(output.iter().map(DataChunkView::num_rows).sum::<usize>(), 4);
    assert!(output.iter().all(|batch| batch.num_columns() == 0));
}

#[test]
fn join_output_keeps_probe_and_build_payload_buffers_shared() {
    let build_key = Arc::new(Int64Array::from(vec![Some(7)])) as ArrayRef;
    let build_payload = Arc::new(Int64Array::from(vec![Some(70)])) as ArrayRef;
    let probe_key = Arc::new(Int64Array::from(vec![Some(7)])) as ArrayRef;
    let probe_payload = Arc::new(Int64Array::from(vec![Some(700)])) as ArrayRef;
    let output = execute(
        plan(
            JoinKind::Inner,
            false,
            vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
            None,
        ),
        crate::pipeline::test_support::dense_view(vec![build_key, Arc::clone(&build_payload)]),
        vec![crate::pipeline::test_support::dense_view(vec![probe_key, Arc::clone(&probe_payload)])],
        None,
    )
        .expect("inner join output views");

    assert_eq!(output.iter().map(DataChunkView::num_rows).sum::<usize>(), 1);
    let probe_source = output[0].resolve(0, 0).unwrap().unwrap().0;
    let build_source = output[0].resolve(1, 0).unwrap().unwrap().0;
    assert!(Arc::ptr_eq(&probe_source, &probe_payload));
    assert!(Arc::ptr_eq(&build_source, &build_payload));
}

#[test]
fn sparse_join_matches_coalesce_across_resumable_probe_quanta() {
    let count = 20_000usize;
    let build_keys = (0..count).step_by(12).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let build_values = build_keys.clone();
    let probe_keys = (0..count).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let probe_values = probe_keys.clone();
    let output = execute(
        plan(JoinKind::Inner, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&build_keys, &build_values),
        vec![view(&probe_keys, &probe_values)],
        None,
    ).expect("sparse resumable inner join");

    assert_eq!(output.iter().map(DataChunkView::num_rows).collect::<Vec<_>>(), vec![1024, 643]);
    assert_eq!(output.iter().map(DataChunkView::num_rows).sum::<usize>(), 1667);
}

#[test]
fn left_join_coalesces_matches_with_unmatched_rows_and_flushes_the_tail() {
    let count = 2_049usize;
    let build_keys = (0..count).step_by(12).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let build_values = build_keys.clone();
    let probe_keys = (0..count).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let probe_values = probe_keys.clone();
    let output = execute(
        plan(JoinKind::Left, false, vec![JoinOutput::Probe(1), JoinOutput::Build(1)], None),
        view(&build_keys, &build_values),
        vec![view(&probe_keys, &probe_values)],
        None,
    ).expect("sparse resumable left join");

    assert_eq!(output.iter().map(DataChunkView::num_rows).collect::<Vec<_>>(), vec![1024, 1024, 1]);
    assert_eq!(output.iter().map(DataChunkView::num_rows).sum::<usize>(), count);
}

#[test]
fn residual_join_keeps_accepted_rows_while_coalescing_probe_quanta() {
    let count = 20_000usize;
    let build_keys = (0..count).step_by(12).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let build_values = build_keys.clone();
    let probe_keys = (0..count).map(|row| Some(row as i64)).collect::<Vec<_>>();
    let probe_values = probe_keys.clone();
    let (residual_plan, residual) = super::residual::residual(i64::MAX);
    let output = execute(
        plan(JoinKind::Inner, false,
             vec![JoinOutput::Probe(1), JoinOutput::Build(1)], Some(residual_plan)),
        view(&build_keys, &build_values),
        vec![view(&probe_keys, &probe_values)],
        Some(residual),
    ).expect("sparse resumable inner join with residual");

    assert_eq!(output.iter().map(DataChunkView::num_rows).collect::<Vec<_>>(), vec![1024, 643]);
    assert_eq!(output.iter().map(DataChunkView::num_rows).sum::<usize>(), 1667);
}
