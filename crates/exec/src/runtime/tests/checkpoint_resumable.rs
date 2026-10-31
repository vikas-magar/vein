use super::*;

use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;
use common::cancellation::CancellationRegistration;
use common::cancellation::CancellationToken;
use common::identifiers::IntermediateSourceId;
use crate::runtime::checkpoint::IntermediateRelation;
use crate::runtime::{QueryExecutionResources, TaskExecutor};
use functions::FunctionRegistry;

fn executor() -> DefaultTaskExecutor {
    DefaultTaskExecutor::new(Arc::new(crate::factory::DefaultExecutorBuilder::new(
        Arc::new(FunctionRegistry::new()),
    )))
}

pub(super) fn source_node(schema: &Arc<types::VeinSchema>, id: IntermediateSourceId) -> Arc<PhysicalPlanNode> {
    plan_node(Arc::clone(schema), PhysicalPlanOperator::Pipeline {
        source: Arc::new(DataSource::Intermediate(id)),
        input_schema: Arc::clone(schema),
        program: Arc::new(ExpressionProgram::empty()),
    })
}

pub(super) async fn register_input(
    resources: &Arc<QueryExecutionResources>,
    source_id: IntermediateSourceId,
    values: Vec<i64>,
) -> (CancellationRegistration, ArrayRef) {
    let schema = int64_schema();
    let relation = IntermediateRelation::new(
        Arc::new(schema.to_arrow()), resources.memory_tracker().clone(),
    );
    let input: ArrayRef = Arc::new(Int64Array::from(values));
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), vec![Arc::clone(&input)])
        .expect("valid test batch");
    use crate::operators::sink::ResumableSinkKernel;
    let mut sink = crate::runtime::checkpoint::IntermediateRelationKernel::new(relation.clone());
    sink.push_view(&crate::pipeline::arrow_adapter::from_record_batch(batch).unwrap()).unwrap();
    sink.finish().unwrap();
    let registration = resources.register_intermediate_source(source_id, relation).unwrap();
    (registration, input)
}

#[tokio::test]
async fn checkpoint_replay_uses_resumable_pipeline_and_retains_arrow_array() {
    let executor = executor();
    let source_id = IntermediateSourceId::new();
    let mut task = task();
    task.plan = plan_with_input(&task, source_node(&int64_schema(), source_id));
    let resources = executor.create_query_resources(&task, CancellationToken::new()).unwrap();
    let (_registration, expected_array) =
        register_input(&resources, source_id, vec![3, 5, 8]).await;

    let result = executor.execute_to_checkpoint_with_resources(&task, resources)
        .await.expect("resumable checkpoint producer");
    assert_eq!(result.row_count, 3);
    let mut replay = result.relation.source().unwrap();
    let view = replay.next_view().unwrap().expect("retained view");
    assert_eq!(view_int64_values(&view, 0), vec![3, 5, 8]);
    let (actual_array, _) = view.resolve(0, 0).unwrap().unwrap();
    assert!(Arc::ptr_eq(&expected_array, actual_array), "replay preserves Arrow ownership");
}

#[tokio::test]
async fn checkpoint_distinct_binds_resumable_operator_and_seals_output() {
    let executor = executor();
    let source_id = IntermediateSourceId::new();
    let schema = int64_schema();
    let mut task = task();
    let input = source_node(&schema, source_id);
    let distinct = plan_node(Arc::clone(&schema), PhysicalPlanOperator::Distinct {
        input,
        plan: AggregatePlan {
            groups: 1,
            estimated_groups: None,
            grouping_sets: Some(vec![vec![0]]),
            emit_empty_group_on_empty_input: false,
            aggs: vec![],
            aggregate_input_types: vec![],
            types: vec![VeinDataType::Int64],
        },
    });
    task.plan = plan_with_input(&task, distinct);
    let resources = executor.create_query_resources(&task, CancellationToken::new()).unwrap();
    let (_registration, _) = register_input(&resources, source_id, vec![3, 3, 5]).await;

    let result = executor.execute_to_checkpoint_with_resources(&task, resources)
        .await.expect("resumable DISTINCT checkpoint producer");
    assert_eq!(result.row_count, 2);
    let mut replay = result.relation.source().unwrap();
    let mut values = Vec::new();
    while let Some(view) = replay.next_view().unwrap() {
        values.extend(view_int64_values(&view, 0));
    }
    values.sort_unstable();
    assert_eq!(values, vec![3, 5]);
}
