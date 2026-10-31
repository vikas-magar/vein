use common::Result;
use std::cmp::Ordering;
use std::num::NonZeroUsize;

use super::super::merge_sort::MergeSortCursor;

#[test]
fn merge_sort_respects_comparison_budget_across_resumptions() -> Result<()> {
    let input = (0..257usize).rev().collect::<Vec<_>>();
    let mut cursor = MergeSortCursor::new(input)?;
    let budget = NonZeroUsize::new(3).expect("nonzero merge budget");
    let mut suspended = 0;

    loop {
        let mut comparisons = 0;
        let finished = cursor.advance(budget, &mut |left, right| {
            comparisons += 1;
            Ok::<Ordering, common::VeinError>(left.cmp(right))
        })?;
        assert!(comparisons <= budget.get());
        if finished {
            break;
        }
        suspended += 1;
    }

    assert!(suspended > 1);
    assert_eq!(cursor.into_values(), (0..257usize).collect::<Vec<_>>());
    Ok(())
}
