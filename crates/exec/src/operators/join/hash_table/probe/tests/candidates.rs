use super::*;

#[test]
fn bounded_step_resumes_a_nonmatching_collision_chain() {
    let mut table = HashTable::new(JoinKeys::new(vec![0]), JoinKeys::new(vec![0]));
    table.insert(view(vec![Some(7); 1_000])).expect("build collision chain");
    table.buckets.fill(999);

    let probe = view(vec![Some(9)]);
    let mut cursor = HashProbe::new(&table, &probe, false).expect("create probe cursor");
    let mut candidates = Vec::new();
    cursor.reserve_candidates_up_to(&mut candidates, 8).expect("reserve small window");

    let mut previous = 0;
    loop {
        let step = cursor
            .step_batch(&mut candidates, 8, 8, || false)
            .expect("advance bounded cursor");
        let examined = cursor.examined as usize;
        assert!(examined - previous <= 8, "one turn exceeded its work budget");
        previous = examined;
        match step {
            HashProbeStep::Runnable => {}
            HashProbeStep::Finished => break,
            other => panic!("no matching key can produce {other:?}"),
        }
    }
    assert_eq!(cursor.examined, 1_000);
    assert!(candidates.is_empty());
}

#[test]
fn step_emits_pending_matches_before_final_completion() {
    let mut table = HashTable::new(JoinKeys::new(vec![0]), JoinKeys::new(vec![0]));
    table.insert(view(vec![Some(7), Some(7)])).expect("build duplicate keys");

    let probe = view(vec![Some(7)]);
    let mut cursor = HashProbe::new(&table, &probe, false).expect("create probe cursor");
    let mut candidates = Vec::new();
    cursor.reserve_candidates_up_to(&mut candidates, 8).expect("reserve output");

    assert_eq!(
        cursor.step_batch(&mut candidates, 8, 8, || false).expect("read final candidates"),
        HashProbeStep::Matches,
    );
    assert_eq!(candidates.len(), 2);
    assert_eq!(
        cursor.step_batch(&mut candidates, 8, 8, || false).expect("complete probe"),
        HashProbeStep::Finished,
    );
}
