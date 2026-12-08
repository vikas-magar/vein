use super::super::AggregatePipelineState;
use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    ErasedResumableOperator, Handoff, InputEvent, OperatorChild, OperatorInputPort,
    OperatorMetadata, OperatorNodeId, OperatorRole, OperatorStep,
};
use arrow::datatypes::SchemaRef;
use common::cancellation::CancellationToken;
use common::protocol::{AggregatePlan, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};
use functions::FunctionRegistry;
use std::sync::Arc;

pub(super) fn execute(
    plan: AggregatePlan,
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    workers: Vec<Vec<DataChunkView>>,
) -> Result<(AggregatePipelineState, Vec<DataChunkView>)> {
    let metadata = Arc::new(OperatorMetadata::new(
        OperatorNodeId::new(2),
        OperatorRole::Transform,
        vec![OperatorChild {
            node: OperatorNodeId::new(1),
            schema: input_schema,
        }],
        Some(output_schema),
    )?);
    let state = AggregatePipelineState::new(
        plan,
        QueryMemoryTracker::unlimited(CancellationToken::new()),
        Arc::new(FunctionRegistry::with_builtins()),
        metadata,
    )?;
    let port = OperatorInputPort::new(0);
    let phase = PipelinePhase::Sink(port);

    for batches in workers {
        let mut stage = state.create_stage(phase)?;
        for batch in batches {
            if !matches!(stage.push_input(port, InputEvent::Batch(batch))?, Handoff::Accepted) {
                return Err(VeinError::internal("aggregate sink unexpectedly retried input"));
            }
            drive_to_input(stage.as_mut())?;
        }
        if !matches!(stage.push_input(port, InputEvent::EndOfInput)?, Handoff::Accepted) {
            return Err(VeinError::internal("aggregate sink unexpectedly retried EOF"));
        }
        drive_to_finish(stage.as_mut())?;
        state.combine_stage(phase, stage.take_local_state()?)?;
    }

    let mut source = state.create_stage(PipelinePhase::Source)?;
    let mut output = Vec::new();
    loop {
        match source.step()? {
            OperatorStep::Output(batch) => {
                output.push(batch);
                source.acknowledge_output()?;
            }
            OperatorStep::Runnable => {}
            OperatorStep::Finished => break,
            _ => return Err(VeinError::internal("aggregate source requested unavailable input")),
        }
    }
    Ok((state, output))
}

fn drive_to_input(stage: &mut dyn ErasedResumableOperator) -> Result<()> {
    loop {
        match stage.step()? {
            OperatorStep::Runnable => {}
            OperatorStep::NeedsInput => return Ok(()),
            _ => return Err(VeinError::internal("aggregate sink left its input state unexpectedly")),
        }
    }
}

fn drive_to_finish(stage: &mut dyn ErasedResumableOperator) -> Result<()> {
    loop {
        match stage.step()? {
            OperatorStep::Runnable => {}
            OperatorStep::Finished => return Ok(()),
            _ => return Err(VeinError::internal("aggregate sink failed to finalize after EOF")),
        }
    }
}
