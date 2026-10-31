use crate::trace::ExecutionTrace;
use common::protocol::{
    AggOpCode, AggregatePlan, DataSource, ExpressionProgram, JoinKind, JoinOutput, JoinPlan,
    LimitSpec, PhysicalPlanNode, PhysicalPlanOperator, SortKey, SortPlan,
};
use std::sync::Arc;
use types::{VeinDataType, VeinSchema};

fn node(operator: PhysicalPlanOperator) -> Arc<PhysicalPlanNode> {
    Arc::new(PhysicalPlanNode {
        output_schema: Arc::new(VeinSchema::empty()),
        operator,
    })
}

fn source() -> Arc<PhysicalPlanNode> {
    node(PhysicalPlanOperator::Pipeline {
        source: Arc::new(DataSource::Memory),
        input_schema: Arc::new(VeinSchema::empty()),
        program: Arc::new(ExpressionProgram::empty()),
    })
}

mod plan;
