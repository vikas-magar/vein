use super::input::ProbeBatch;
use super::{JoinProbeStage, OUTPUT_BATCH_ROWS, WORK_QUANTUM};
use crate::operators::join::hash_table::probe::HashProbeStep;
use crate::operators::join::rows::{JoinType, OutputRow};
use crate::pipeline::resumable::OperatorStep;
use common::{Result, VeinError};
use std::convert::Infallible;

pub(super) fn drive(stage: &mut JoinProbeStage) -> Result<OperatorStep<Infallible>> {
    let mut batch = stage.batch.take().ok_or_else(|| VeinError::internal("join probe batch disappeared"))?;
    if !batch.probe_finished {
        let pending_rows = stage.output_rows.len();
        let output_room = OUTPUT_BATCH_ROWS.saturating_sub(pending_rows).max(1);
        let candidate_limit = batch.candidate_limit.min(output_room);
        match batch.cursor.step_batch(&mut batch.candidates, candidate_limit, WORK_QUANTUM, || false)? {
            HashProbeStep::Matches => {
                let output = accept_matches(stage, &mut batch)?;
                stage.batch = Some(batch);
                return Ok(output.map_or(OperatorStep::Runnable, OperatorStep::Output));
            }
            HashProbeStep::Runnable => {
                stage.batch = Some(batch);
                return Ok(OperatorStep::Runnable);
            }
            HashProbeStep::Stopped => {
                stage.batch = Some(batch);
                return Ok(OperatorStep::Runnable);
            }
            HashProbeStep::Finished => batch.probe_finished = true,
        }
    }
    let (output, done) = super::unmatched::finish_probe_batch(stage, &mut batch)?;
    if !done { stage.batch = Some(batch); }
    Ok(output.map_or_else(|| OperatorStep::Runnable, OperatorStep::Output))
}

fn accept_matches(stage: &mut JoinProbeStage, batch: &mut ProbeBatch) -> Result<Option<crate::pipeline::DataChunkView>> {
    if stage.residual_output.is_some() {
        let table = stage.table()?;
        stage.residual_rows.clear();
        stage.residual_rows.extend(batch.candidates.iter().map(|&(probe, build)| OutputRow {
            probe: Some(probe),
            build: Some(build),
        }));
        let candidate_view = stage.residual_output.as_mut()
            .ok_or_else(|| VeinError::internal("join residual composer disappeared"))?
            .compose(&table, Some(&batch.view), &stage.probe_types, &stage.residual_rows)?;
        let filtered = stage.residual_processor.as_mut()
            .ok_or_else(|| VeinError::internal("join residual processor disappeared"))?
            .process(candidate_view)?;
        let mut retained = 0;
        if let Some(filtered) = filtered {
            let mut previous = None;
            for position in 0..filtered.selection().size() {
                let candidate = filtered.selection().get_index(position);
                if previous.is_some_and(|old| candidate <= old) {
                    return Err(VeinError::internal("join residual must preserve candidate order"));
                }
                let row = batch.candidates.get(candidate)
                    .copied().ok_or_else(|| VeinError::internal("join residual selection is outside candidates"))?;
                batch.candidates[retained] = row;
                retained += 1;
                previous = Some(candidate);
            }
        }
        batch.candidates.truncate(retained);
    }

    let table = stage.table()?;
    for &(probe, (chunk, row)) in &batch.candidates {
        if batch.cursor.accept(probe as usize) && stage.join_type == JoinType::Single {
            return Err(VeinError::stage("join", "scalar subquery returned more than one row"));
        }
        if stage.join_type.tracks_build_matches() {
            stage.build_matches.as_mut().ok_or_else(|| VeinError::internal("join build match set is missing"))?
                .mark(&table, chunk, row)?;
        }
    }

    for &(probe, build) in &batch.candidates {
        match stage.join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full | JoinType::Single | JoinType::Cross =>
                stage.output_rows.push(OutputRow { probe: Some(probe), build: Some(build) }),
            JoinType::Semi => stage.output_rows.push(OutputRow { probe: Some(probe), build: None }),
            JoinType::Anti | JoinType::NullAwareAnti | JoinType::RightSemi | JoinType::RightAnti => {}
        }
    }
    if stage.output_rows.is_empty() { return Ok(None); }
    if stage.output_rows.len() < OUTPUT_BATCH_ROWS { return Ok(None); }
    super::unmatched::flush_probe_output(stage, &batch.view)
}
