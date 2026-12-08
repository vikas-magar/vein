use super::super::{SortExecutionConfig, SortPipelineState};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use crate::pipeline::resumable::{
    Handoff, InputEvent, OperatorChild, OperatorInputPort, OperatorMetadata, OperatorNodeId,
    OperatorRole, OperatorStep,
};
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use common::cancellation::CancellationToken;
use common::protocol::{LimitSpec, SortKey, SortPlan, pipeline_graph::PipelinePhase};
use common::{Result, VeinError};
use std::num::NonZeroUsize;
use std::sync::Arc;

pub(super) fn config(work: usize, output: usize) -> SortExecutionConfig {
    SortExecutionConfig::new(
        NonZeroUsize::new(work).expect("nonzero work quantum"),
        NonZeroUsize::new(output).expect("nonzero output bound"),
    )
}

pub(super) fn plan(column: u32, nulls_first: bool) -> SortPlan {
    SortPlan {
        keys: vec![SortKey {
            column,
            ascending: true,
            nulls_first,
        }],
        limit: None,
    }
}

pub(super) fn view(values: Vec<Option<i64>>) -> DataChunkView {
    let rows = values.len();
    crate::pipeline::test_support::selected_view(
        vec![Arc::new(Int64Array::from(values))],
        common::arrow::SelectionVector::new_dense(rows),
    )
}

pub(super) fn metadata(columns: usize) -> Arc<OperatorMetadata> {
    let schema = Arc::new(Schema::new(
        (0..columns)
            .map(|index| Field::new(format!("c{index}"), DataType::Int64, true))
            .collect::<Vec<_>>(),
    ));
    Arc::new(
        OperatorMetadata::new(
            OperatorNodeId::new(2),
            OperatorRole::Transform,
            vec![OperatorChild {
                node: OperatorNodeId::new(1),
                schema: Arc::clone(&schema),
            }],
            Some(schema),
        )
            .expect("sort metadata"),
    )
}

pub(super) fn execute(
    sort_plan: SortPlan,
    limit: Option<LimitSpec>,
    inputs: Vec<DataChunkView>,
    config: SortExecutionConfig,
) -> Result<(usize, Vec<DataChunkView>)> {
    execute_projected(sort_plan, limit, None, 1, inputs, config)
}

pub(super) fn execute_projected(
    sort_plan: SortPlan,
    limit: Option<LimitSpec>,
    output_columns: Option<usize>,
    input_columns: usize,
    inputs: Vec<DataChunkView>,
    config: SortExecutionConfig,
) -> Result<(usize, Vec<DataChunkView>)> {
    let tracker = QueryMemoryTracker::unlimited(CancellationToken::new());
    let state = SortPipelineState::new(
        sort_plan,
        output_columns,
        limit,
        tracker,
        config,
        metadata(input_columns),
    )?;
    let port = OperatorInputPort::new(0);
    let phase = PipelinePhase::Sink(port);
    let mut sink = state.create_stage(phase)?;
    for input in inputs {
        if !matches!(
            sink.push_input(port, InputEvent::Batch(input))?,
            Handoff::Accepted
        ) {
            return Err(VeinError::internal(
                "sort sink unexpectedly retried a batch",
            ));
        }
        drive_sink(sink.as_mut(), false)?;
    }
    if !matches!(
        sink.push_input(port, InputEvent::EndOfInput)?,
        Handoff::Accepted
    ) {
        return Err(VeinError::internal("sort sink unexpectedly retried EOF"));
    }
    drive_sink(sink.as_mut(), true)?;
    state.combine_stage(phase, sink.take_local_state()?)?;

    let mut source = state.create_stage(PipelinePhase::Source)?;
    let mut output = Vec::new();
    let mut suspensions = 0;
    loop {
        match source.step()? {
            OperatorStep::Output(batch) => {
                output.push(batch);
                source.acknowledge_output()?;
            }
            OperatorStep::Runnable => suspensions += 1,
            OperatorStep::Finished => break,
            _ => {
                return Err(VeinError::internal(
                    "sort output requested unavailable input",
                ));
            }
        }
    }
    Ok((suspensions, output))
}

pub(super) fn drive_sink(
    stage: &mut dyn crate::pipeline::resumable::ErasedResumableOperator,
    finishing: bool,
) -> Result<()> {
    loop {
        match stage.step()? {
            OperatorStep::Runnable => {}
            OperatorStep::NeedsInput if !finishing => return Ok(()),
            OperatorStep::Finished if finishing => return Ok(()),
            _ => return Err(VeinError::internal("sort sink left its expected phase")),
        }
    }
}

pub(super) fn read_ints(view: &DataChunkView) -> Vec<Option<i64>> {
    (0..view.num_rows())
        .map(|row| {
            if view.is_null(0, row).expect("resolve nullness") {
                return None;
            }
            let (array, index) = view.resolve(0, row).expect("resolve").expect("non-null slot");
            let values = array.as_any().downcast_ref::<Int64Array>().expect("i64");
            Some(values.value(index))
        })
        .collect()
}

pub(super) fn read_array(view: &DataChunkView, column: usize, row: usize) -> (ArrayRef, usize) {
    let (array, row) = view
        .resolve(column, row)
        .expect("resolve")
        .expect("valid slot");
    (Arc::clone(array), row)
}

pub(super) fn limit(offset: u64, count: u64) -> LimitSpec {
    LimitSpec { offset, count }
}
