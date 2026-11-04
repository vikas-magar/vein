use super::*;
use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::{
    BatchProcessor, ErasedResumableOperator, Handoff, InputEvent, OperatorChild,
    OperatorInputPort, OperatorMetadata, OperatorNodeId, OperatorRole, OperatorStep,
};
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use common::cancellation::CancellationToken;
use common::protocol::pipeline_graph::PipelinePhase;
use common::protocol::{JoinKind, JoinOutput, JoinPlan, JoinResidualPlan};
use std::sync::Arc;
use types::VeinDataType;

mod existence;
mod lifecycle;
mod parallelism;
mod residual;
mod semantics;

fn view(keys: &[Option<i64>], values: &[Option<i64>]) -> DataChunkView {
    crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from(keys.to_vec())) as ArrayRef,
        Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
    ])
}

fn plan(kind: JoinKind, cross: bool, outputs: Vec<JoinOutput>, residual: Option<JoinResidualPlan>) -> JoinPlan {
    let keys = if cross { Vec::new() } else { vec![0] };
    JoinPlan {
        join_type: kind,
        probe_keys: keys.clone(),
        build_keys: keys,
        residual,
        outputs,
        probe_types: vec![VeinDataType::Int64; 2],
        build_types: vec![VeinDataType::Int64; 2],
    }
}

fn execute(plan: JoinPlan, build: DataChunkView, probes: Vec<DataChunkView>, residual: Option<Arc<dyn BatchProcessor>>) -> common::Result<Vec<DataChunkView>> {
    let metadata = metadata(&plan)?;
    let state = JoinPipelineState::new(plan, metadata, QueryMemoryTracker::unlimited(CancellationToken::new()), residual)?;
    let mut build_stage = state.create_stage(PipelinePhase::Sink(OperatorInputPort::new(1)))?;
    assert!(matches!(build_stage.push_input(OperatorInputPort::new(1), InputEvent::Batch(build))?, Handoff::Accepted));
    drive_until_blocked(build_stage.as_mut(), &mut Vec::new())?;
    assert!(matches!(build_stage.push_input(OperatorInputPort::new(1), InputEvent::EndOfInput)?, Handoff::Accepted));
    drive_to_finish(build_stage.as_mut(), &mut Vec::new())?;
    state.combine_stage(PipelinePhase::Sink(OperatorInputPort::new(1)), build_stage.take_local_state()?)?;

    let mut probe_stage = state.create_stage(PipelinePhase::Transform(OperatorInputPort::new(0)))?;
    let mut output = Vec::new();
    for probe in probes {
        assert!(matches!(probe_stage.push_input(OperatorInputPort::new(0), InputEvent::Batch(probe))?, Handoff::Accepted));
        drive_until_blocked(probe_stage.as_mut(), &mut output)?;
    }
    assert!(matches!(probe_stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput)?, Handoff::Accepted));
    drive_to_finish(probe_stage.as_mut(), &mut output)?;
    state.combine_stage(PipelinePhase::Transform(OperatorInputPort::new(0)), probe_stage.take_local_state()?)?;
    Ok(output)
}

fn metadata(plan: &JoinPlan) -> common::Result<Arc<OperatorMetadata>> {
    let field = || Field::new("v", DataType::Int64, true);
    let child_schema = Arc::new(Schema::new(vec![field(), field()]));
    let output_schema = Arc::new(Schema::new(vec![Field::new("o", DataType::Int64, true); plan.outputs.len()]));
    Ok(Arc::new(OperatorMetadata::new(
        OperatorNodeId::new(1), OperatorRole::Transform,
        vec![OperatorChild { node: OperatorNodeId::new(2), schema: Arc::clone(&child_schema) },
             OperatorChild { node: OperatorNodeId::new(3), schema: child_schema }],
        Some(output_schema))?))
}

fn drive_until_blocked(stage: &mut dyn ErasedResumableOperator, output: &mut Vec<DataChunkView>) -> common::Result<()> {
    loop {
        match stage.step()? {
            OperatorStep::Output(view) => {
                output.push(view);
                stage.acknowledge_output()?;
            }
            OperatorStep::Runnable => {}
            OperatorStep::NeedsInput => return Ok(()),
            other => return Err(common::VeinError::internal(format!("unexpected join stage status: {}", status(&other)))),
        }
    }
}

fn drive_to_finish(stage: &mut dyn ErasedResumableOperator, output: &mut Vec<DataChunkView>) -> common::Result<()> {
    loop {
        match stage.step()? {
            OperatorStep::Output(view) => {
                output.push(view);
                stage.acknowledge_output()?;
            }
            OperatorStep::Runnable => {}
            OperatorStep::Finished => return Ok(()),
            other => return Err(common::VeinError::internal(format!("unexpected final join stage status: {}", status(&other)))),
        }
    }
}

fn status<W>(step: &OperatorStep<W>) -> &'static str {
    match step {
        OperatorStep::Output(_) => "Output",
        OperatorStep::Runnable => "Runnable",
        OperatorStep::NeedsInput => "NeedsInput",
        OperatorStep::StopInput => "StopInput",
        OperatorStep::Blocked(_) => "Blocked",
        OperatorStep::Finished => "Finished",
    }
}

fn values(chunks: &[DataChunkView], column: usize) -> Vec<Option<i64>> {
    chunks.iter().flat_map(|chunk| {
        let array = crate::pipeline::test_support::materialized_column::<Int64Array>(chunk, column);
        (0..array.len()).map(move |row| array.is_valid(row).then(|| array.value(row)))
    }).collect()
}

fn output_pairs(chunks: &[DataChunkView]) -> Vec<(Option<i64>, Option<i64>)> {
    values(chunks, 0).into_iter().zip(values(chunks, 1)).collect()
}
