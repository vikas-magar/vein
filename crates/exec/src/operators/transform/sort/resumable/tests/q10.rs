use super::support::*;

#[test]
fn q10_sized_result_drains_across_many_bounded_batches() {
    const Q10_OUTPUT_ROWS: i64 = 43_838;
    const OUTPUT_BATCH_ROWS: usize = 257;
    let input = (0..Q10_OUTPUT_ROWS).rev().map(Some).collect::<Vec<_>>();
    let (_, output) = execute(
        plan(0, false), None, vec![view(input)], config(512, OUTPUT_BATCH_ROWS),
    ).expect("large resumable sort");
    assert_eq!(output.len(), 171, "Q10 output must use bounded batches");
    assert!(output.iter().all(|batch| batch.num_rows() <= OUTPUT_BATCH_ROWS));
    let values = output.iter().flat_map(read_ints).collect::<Vec<_>>();
    assert_eq!(values, (0..Q10_OUTPUT_ROWS).map(Some).collect::<Vec<_>>());
}
