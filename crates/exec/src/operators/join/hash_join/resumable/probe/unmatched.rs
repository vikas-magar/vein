use super::input::ProbeBatch;
use super::{JoinProbeStage, OUTPUT_BATCH_ROWS, WORK_QUANTUM};
use crate::operators::join::rows::{JoinType, OutputRow};
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::OperatorStep;
use common::{Result, VeinError};
use std::convert::Infallible;

pub(super) fn finish_probe_batch(
    stage: &mut JoinProbeStage,
    batch: &mut ProbeBatch,
) -> Result<(Option<DataChunkView>, bool)> {
    if !matches!(stage.join_type, JoinType::Left | JoinType::Full | JoinType::Single | JoinType::Anti | JoinType::NullAwareAnti) {
        return Ok((flush_probe_output(stage, &batch.view)?, true));
    }
    let table = stage.table()?;
    if stage.join_type == JoinType::NullAwareAnti && table.has_null_keys() {
        return Ok((flush_probe_output(stage, &batch.view)?, true));
    }
    let mut inspected = 0;
    while batch.unmatched_position < batch.view.num_rows()
        && inspected < WORK_QUANTUM
        && stage.output_rows.len() < OUTPUT_BATCH_ROWS
    {
        let row = batch.unmatched_position;
        batch.unmatched_position += 1;
        inspected += 1;
        let matched = batch.cursor.matched(row);
        let keep = match stage.join_type {
            JoinType::Anti => !matched,
            JoinType::NullAwareAnti => !matched && (table.is_empty() || !batch.cursor.is_null(row)?),
            JoinType::Left | JoinType::Full | JoinType::Single => !matched,
            _ => false,
        };
        if keep { stage.output_rows.push(OutputRow { probe: Some(row as u32), build: None }); }
    }
    let done = batch.unmatched_position == batch.view.num_rows();
    if stage.output_rows.len() >= OUTPUT_BATCH_ROWS || done {
        return Ok((flush_probe_output(stage, &batch.view)?, done));
    }
    Ok((None, false))
}

pub(super) fn flush_probe_output(
    stage: &mut JoinProbeStage,
    probe: &DataChunkView,
) -> Result<Option<DataChunkView>> {
    if stage.output_rows.is_empty() { return Ok(None); }
    let table = stage.table()?;
    let output = stage.output.compose(&table, Some(probe), &stage.probe_types, &stage.output_rows)?;
    stage.output_rows.clear();
    Ok(Some(output))
}

pub(super) fn finish_build_side(stage: &mut JoinProbeStage) -> Result<OperatorStep<Infallible>> {
    let table = stage.table()?;
    if !stage.join_type.tracks_build_matches() {
        stage.finished = true;
        return Ok(OperatorStep::Finished);
    }
    stage.output_rows.clear();
    let mut inspected = 0;
    while stage.build_output_position < table.build_row_count() && inspected < WORK_QUANTUM {
        let index = stage.build_output_position;
        stage.build_output_position += 1;
        inspected += 1;
        let (chunk, row) = table.build_row_at(index)
            .ok_or_else(|| VeinError::internal("join build row cursor is outside retained rows"))?;
        let matched = stage.build_matches.as_ref()
            .ok_or_else(|| VeinError::internal("join build match set is missing"))?
            .contains(chunk, row)?;
        if matched == (stage.join_type == JoinType::RightSemi) {
            stage.output_rows.push(OutputRow { probe: None, build: Some((chunk, row)) });
        }
    }
    if !stage.output_rows.is_empty() {
        let output = stage.output.compose(&table, None, &stage.probe_types, &stage.output_rows)?;
        return Ok(OperatorStep::Output(output));
    }
    if stage.build_output_position < table.build_row_count() { return Ok(OperatorStep::Runnable); }
    stage.finished = true;
    Ok(OperatorStep::Finished)
}
