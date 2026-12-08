use super::*;
use crate::operators::aggregate::*;
use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::{InputEvent, OperatorChild, OperatorInputPort, OperatorNodeId, OperatorRole, OperatorStep};
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use functions::AggregateAccumulator;

mod codec;
mod ownership;

fn plan(estimate: Option<u64>) -> AggregatePlan {
    AggregatePlan {
        groups: 1,
        estimated_groups: estimate,
        grouping_sets: None,
        emit_empty_group_on_empty_input: false,
        aggs: vec![AggOpCode::Count],
        aggregate_input_types: vec![VeinDataType::Int64],
        types: vec![VeinDataType::Int64; 2],
    }
}

fn state(estimate: Option<u64>, tracker: QueryMemoryTracker) -> AggregatePipelineState {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("count", DataType::Int64, true),
    ]));
    let metadata = Arc::new(OperatorMetadata::new(
        OperatorNodeId::new(0), OperatorRole::Transform,
        vec![OperatorChild { node: OperatorNodeId::new(1), schema: Arc::clone(&schema) }],
        Some(schema),
    ).unwrap());
    AggregatePipelineState::new(plan(estimate), tracker, Arc::new(FunctionRegistry::with_builtins()), metadata).unwrap()
}

fn phase() -> PipelinePhase { PipelinePhase::Sink(OperatorInputPort::new(0)) }

fn worker(state: &AggregatePipelineState) -> AggregateSink {
    let mut stage = state.create_stage(phase()).unwrap();
    stage.push_input(OperatorInputPort::new(0), InputEvent::EndOfInput).unwrap();
    assert!(matches!(stage.step().unwrap(), OperatorStep::Finished));
    *stage.take_local_state().unwrap().downcast::<AggregateSink>().unwrap()
}

#[test]
fn local_creation_does_not_multiply_global_cardinality_reservations() {
    let tracker = QueryMemoryTracker::unlimited(common::cancellation::CancellationToken::new());
    let state = state(Some(1_000_000), tracker.clone());
    let before = tracker.used();
    assert!(before > 0);
    let locals = (0..4).map(|_| worker(&state)).collect::<Vec<_>>();
    assert_eq!(tracker.used(), before);
    for local in locals {
        assert_eq!(local.plan.estimated_groups, None);
        assert_eq!(local.group_count(), 0);
        state.combine_stage(phase(), Box::new(local)).unwrap();
    }
    assert_eq!(state.canonical.lock().unwrap().plan.estimated_groups, Some(1_000_000));
    drop(state);
    assert_eq!(tracker.used(), 0);
}
