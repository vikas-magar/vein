use super::super::{DefaultPipelineStageBuilder, PipelineStageBuilder};
use super::support::{scan_with_statistics, test_column};
use common::protocol::{LimitSpec, PhysicalPlanOperator};
use plan::schema::{ResolvedColumn, VeinSchema};
use plan::{LogicalExpr, LogicalPlan, SortKey as LogicalSortKey};
use std::sync::Arc;

fn ordered(input: LogicalPlan, schema: &VeinSchema, column: &Arc<ResolvedColumn>) -> LogicalPlan {
    LogicalPlan::Sort {
        input: Box::new(input),
        sort_keys: vec![LogicalSortKey {
            expr: LogicalExpr::Column(Arc::clone(column)),
            asc: true,
            nulls_first: false,
        }],
        schema: Box::new(schema.clone()),
    }
}

#[test]
fn direct_limit_over_sort_lowers_as_local_and_global_top_n() {
    let key = test_column(1, "key");
    let schema = VeinSchema::new(vec![Arc::clone(&key)]);
    let scan = scan_with_statistics("records", 100, &[(Arc::clone(&key), 100)]);
    let query = LogicalPlan::Limit {
        input: Box::new(ordered(scan, &schema, &key)),
        offset: 7,
        count: 10,
        schema: Box::new(schema),
    };

    let stage = DefaultPipelineStageBuilder::new()
        .build(&query)
        .expect("ORDER followed directly by LIMIT should build a Top-N");
    let task = stage.tasks.first().expect("query task");
    let PhysicalPlanOperator::Sink { input, .. } = &task.plan.root.operator else {
        panic!("canonical physical plan should have a sink root");
    };
    let PhysicalPlanOperator::Sort { input, plan, .. } = &input.operator else {
        panic!("the adjacent LIMIT should be fused into the sort");
    };

    assert_eq!(plan.limit, Some(LimitSpec { offset: 7, count: 10 }));
    assert!(matches!(input.operator, PhysicalPlanOperator::Pipeline { .. }));
}

#[test]
fn limit_below_sort_remains_a_distinct_semantic_boundary() {
    let key = test_column(1, "key");
    let schema = VeinSchema::new(vec![Arc::clone(&key)]);
    let scan = scan_with_statistics("records", 100, &[(Arc::clone(&key), 100)]);
    let limited = LogicalPlan::Limit {
        input: Box::new(scan),
        offset: 3,
        count: 20,
        schema: Box::new(schema.clone()),
    };
    let query = ordered(limited, &schema, &key);

    let stage = DefaultPipelineStageBuilder::new()
        .build(&query)
        .expect("ORDER over a limited input should preserve its ordering boundary");
    let task = stage.tasks.first().expect("query task");
    let PhysicalPlanOperator::Sink { input, .. } = &task.plan.root.operator else {
        panic!("canonical physical plan should have a sink root");
    };
    let PhysicalPlanOperator::Sort { input, plan, .. } = &input.operator else {
        panic!("ORDER should remain above its input limit");
    };

    assert_eq!(plan.limit, None);
    assert!(matches!(input.operator, PhysicalPlanOperator::Limit { .. }));
}
