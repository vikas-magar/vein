use super::support::*;
use crate::operators::transform::sort::top_n_heap::{BoundedTopN, TopNChange};
use arrow::array::{ArrayRef, Int64Array};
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
