use super::support::*;

#[test]
fn output_cursor_suspends_repeatedly_and_requires_acknowledgement() {
    let values = (0..257).rev().map(Some).collect::<Vec<_>>();
    let (suspensions, output) = execute(
        plan(0, false), None, vec![view(values)], config(7, 5),
    ).expect("repeated resumable execution");
    assert!(suspensions > 10, "indexing and merge phases must yield");
    assert!(output.len() > 1, "output is emitted through bounded batches");
    assert!(output.iter().all(|batch| batch.num_rows() <= 5));
    assert_eq!(output.iter().flat_map(read_ints).collect::<Vec<_>>(),
               (0..257).map(Some).collect::<Vec<_>>());
}
