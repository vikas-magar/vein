use super::*;

#[test]
fn semi_and_anti_emit_each_probe_row_at_most_once() {
    let build = view(&[Some(1), Some(1)], &[Some(10), Some(11)]);
    let probe = vec![view(&[Some(1), Some(1), Some(2)], &[Some(100), Some(101), Some(200)])];

    let semi = execute(
        plan(JoinKind::Semi, false, vec![JoinOutput::Probe(1)], None),
        build.clone(), probe.clone(), None,
    ).expect("semi join");
    assert_eq!(values(&semi, 0), vec![Some(100), Some(101)]);

    let anti = execute(
        plan(JoinKind::Anti, false, vec![JoinOutput::Probe(1)], None),
        build, probe, None,
    ).expect("anti join");
    assert_eq!(values(&anti, 0), vec![Some(200)]);
}

#[test]
fn right_semi_and_anti_emit_build_rows_with_correct_multiplicity() {
    let build = view(&[Some(1), Some(1), Some(2)], &[Some(10), Some(11), Some(20)]);
    let probe = vec![view(&[Some(1)], &[Some(100)])];

    let semi = execute(
        plan(JoinKind::RightSemi, false, vec![JoinOutput::Build(1)], None),
        build.clone(), probe.clone(), None,
    ).expect("right semi join");
    assert_eq!(values(&semi, 0), vec![Some(10), Some(11)]);

    let anti = execute(
        plan(JoinKind::RightAnti, false, vec![JoinOutput::Build(1)], None),
        build, probe, None,
    ).expect("right anti join");
    assert_eq!(values(&anti, 0), vec![Some(20)]);
}

#[test]
fn null_aware_anti_observes_probe_and_build_null_semantics() {
    let probe = vec![view(&[Some(1), Some(2), None], &[Some(10), Some(20), Some(30)])];
    let no_null_build = view(&[Some(1)], &[Some(100)]);
    let output = execute(
        plan(JoinKind::NullAwareAnti, false, vec![JoinOutput::Probe(1)], None),
        no_null_build, probe.clone(), None,
    ).expect("null-aware anti without build nulls");
    assert_eq!(values(&output, 0), vec![Some(20)]);

    let build_with_null = view(&[Some(1), None], &[Some(100), Some(200)]);
    let output = execute(
        plan(JoinKind::NullAwareAnti, false, vec![JoinOutput::Probe(1)], None),
        build_with_null, probe, None,
    ).expect("null-aware anti with build null");
    assert!(output.is_empty(), "a build NULL makes NOT IN unknown for every unmatched probe");
}
