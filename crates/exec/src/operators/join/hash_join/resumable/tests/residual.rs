use super::*;
use arrow::array::Int64Array;

#[derive(Clone)]
struct BuildValueBelow(i64);

impl BatchProcessor for BuildValueBelow {
    fn process(&mut self, input: DataChunkView) -> common::Result<Option<DataChunkView>> {
        let values = crate::pipeline::test_support::materialized_column::<Int64Array>(&input, 0);
        let selected = (0..input.num_rows())
            .filter(|&row| values.is_valid(row) && values.value(row) < self.0)
            .collect::<Vec<_>>();
        Ok(Some(input.select_logical_rows(&selected)?))
    }

    fn fork(&self) -> common::Result<Box<dyn BatchProcessor>> {
        Ok(Box::new(self.clone()))
    }
}

pub(super) fn residual(threshold: i64) -> (JoinResidualPlan, Arc<dyn BatchProcessor>) {
    (
        JoinResidualPlan {
            input_columns: vec![JoinOutput::Build(1)],
            program: Arc::new(common::protocol::ExpressionProgram::empty()),
        },
        Arc::new(BuildValueBelow(threshold)),
    )
}

#[test]
fn full_join_marks_only_rows_accepted_by_the_residual() {
    let (residual_plan, processor) = residual(5);
    let output = execute(
        plan(
            JoinKind::Full,
            false,
            vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
            Some(residual_plan),
        ),
        view(&[Some(7), Some(7), Some(7)], &[Some(2), Some(9), Some(4)]),
        vec![view(&[Some(7)], &[Some(70)])],
        Some(processor),
    )
        .expect("full join with residual");

    let mut pairs = output_pairs(&output);
    pairs.sort_unstable();
    assert_eq!(
        pairs,
        vec![(None, Some(9)), (Some(70), Some(2)), (Some(70), Some(4))]
    );
}

#[test]
fn left_join_preserves_probe_when_every_candidate_fails_residual() {
    let (residual_plan, processor) = residual(5);
    let output = execute(
        plan(
            JoinKind::Left,
            false,
            vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
            Some(residual_plan),
        ),
        view(&[Some(7)], &[Some(9)]),
        vec![view(&[Some(7)], &[Some(70)])],
        Some(processor),
    )
        .expect("left join with rejecting residual");

    assert_eq!(output_pairs(&output), vec![(Some(70), None)]);
}

#[test]
fn right_join_keeps_false_and_null_residual_build_rows_unmatched() {
    let (residual_plan, processor) = residual(5);
    let output = execute(
        plan(
            JoinKind::Right,
            false,
            vec![JoinOutput::Probe(1), JoinOutput::Build(1)],
            Some(residual_plan),
        ),
        view(&[Some(7), Some(7), Some(7)], &[Some(2), Some(9), None]),
        vec![view(&[Some(7)], &[Some(70)])],
        Some(processor),
    )
    .expect("right join with false and NULL residuals");

    let mut pairs = output_pairs(&output);
    pairs.sort_unstable();
    assert_eq!(pairs, vec![(None, None), (None, Some(9)), (Some(70), Some(2))]);
}

#[test]
fn residual_can_read_columns_excluded_from_join_output() {
    let (residual_plan, processor) = residual(5);
    let output = execute(
        plan(
            JoinKind::Full,
            false,
            vec![JoinOutput::Probe(0), JoinOutput::Build(0)],
            Some(residual_plan),
        ),
        view(&[Some(7), Some(7)], &[Some(2), Some(9)]),
        vec![view(&[Some(7)], &[Some(70)])],
        Some(processor),
    )
    .expect("residual-only input column");

    let mut keys = output_pairs(&output);
    keys.sort_unstable();
    assert_eq!(keys, vec![(None, Some(7)), (Some(7), Some(7))]);
}
