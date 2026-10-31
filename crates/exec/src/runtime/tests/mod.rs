use super::*;
pub(super) use crate::operators::join::JoinType;
use crate::operators::source::MemorySource;
pub(super) use crate::pipeline::{DataChunkView, Source};
pub(super) use crate::runtime::join_utils::join_type;
use crate::spill::LocalSpillStorage;
pub(super) use crate::spill::SpillStorage;
pub(super) use arrow::array::Array;
pub(super) use common::Result;
pub(super) use common::cancellation::CancellationToken;
use common::identifiers::{QueryId, RequestId, StageId, TaskId};
pub(super) use common::protocol::{
    AggOpCode, AggregatePlan, BinaryExprOp, DataFileFormatId, DataSink,
    ExecuteTask, ExecutionMode, ExprKind, ExpressionProgram, ExpressionStep, FileScanTask, JoinKind,
    JoinOutput, JoinPlan, LimitSpec, PhysicalExpr, PhysicalPlan, PhysicalPlanNode,
    PhysicalPlanOperator, SortKey, SortPlan,
};
pub(super) use error::VeinError;
pub(super) use std::sync::Mutex;
pub(super) use std::sync::atomic::{AtomicUsize, Ordering};
pub(super) use types::{LogicalLiteral, VeinDataType};

mod fixtures;
mod join_execution;
mod join_semantics;
mod memory;
mod operator_contract;
mod parallel_execution;
mod pipeline_joins;
mod pipeline_ordering;
mod scan;
mod spill;
mod task_output;
mod view_contract;
mod view_streaming;
mod zero_copy_e2e;
mod expression_pipeline;
mod query_scope;
mod checkpoint_resumable;
mod provider_units;
mod scan_worker;

pub(in crate::runtime::tests) use fixtures::*;

pub(in crate::runtime::tests) fn view_int64_values(
    view: &DataChunkView,
    column: usize,
) -> Vec<i64> {
    (0..view.num_rows())
        .map(|row| {
            let (array, physical_row) = view
                .resolve(column, row)
                .expect("resolve view column")
                .expect("expected non-null view row");
            array
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("Int64 view column")
                .value(physical_row)
        })
        .collect()
}

pub(in crate::runtime::tests) fn view_nullable_int64_values(
    view: &DataChunkView,
    column: usize,
) -> Vec<Option<i64>> {
    (0..view.num_rows())
        .map(|row| {
            let (array, physical_row) = view
                .resolve(column, row)
                .expect("resolve view column")
                ?;
            let values = array
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("Int64 view column");
            values.is_valid(physical_row).then(|| values.value(physical_row))
        })
        .collect()
}

pub(in crate::runtime::tests) fn column_expr(index: u32, return_type: VeinDataType) -> PhysicalExpr {
    PhysicalExpr { return_type, kind: ExprKind::Column { index } }
}

pub(in crate::runtime::tests) fn literal_expr(
    value: LogicalLiteral,
    return_type: VeinDataType,
) -> PhysicalExpr {
    PhysicalExpr { return_type, kind: ExprKind::Literal(value) }
}

pub(in crate::runtime::tests) fn binary_expr(
    op: BinaryExprOp,
    left: PhysicalExpr,
    right: PhysicalExpr,
    return_type: VeinDataType,
) -> PhysicalExpr {
    PhysicalExpr {
        return_type,
        kind: ExprKind::Binary { op, left: Box::new(left), right: Box::new(right) },
    }
}

pub(in crate::runtime::tests) fn filter_program(predicate: PhysicalExpr) -> Arc<ExpressionProgram> {
    Arc::new(ExpressionProgram {
        steps: vec![ExpressionStep::Filter(predicate)],
    })
}

pub(in crate::runtime::tests) fn projection_program(
    expressions: Vec<PhysicalExpr>,
) -> Arc<ExpressionProgram> {
    Arc::new(ExpressionProgram {
        steps: vec![ExpressionStep::Projection(expressions)],
    })
}
