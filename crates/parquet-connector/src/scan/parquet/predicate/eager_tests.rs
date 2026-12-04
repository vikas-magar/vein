use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use common::protocol::{BinaryExprOp, ExprKind, PhysicalExpr, ScanPredicate, ScanPredicateStage};
use exec::expression::eval::{ExpressionKernelProvider, ExpressionKernelRegistry};
use exec::pipeline::arrow_adapter::from_record_batch;
use exec::runtime::filter::RuntimeFilterSet;
use functions::FunctionRegistry;
use types::{ColumnId, LogicalLiteral, ResolvedColumn, VeinDataType, VeinSchema};

use crate::scan::parquet::metrics::ScanPredicateMetrics;

use super::EagerPredicatePipeline;

#[test]
fn eager_predicate_matches_row_filter_and_keeps_arrow_buffers_shared() {
    let key = Arc::new(ResolvedColumn::new(ColumnId(0), "key", None, VeinDataType::Int64));
    let value = Arc::new(ResolvedColumn::new(ColumnId(1), "value", None, VeinDataType::Int64));
    let input_schema = Arc::new(VeinSchema::new(vec![Arc::clone(&key)]));
    let stage = ScanPredicateStage {
        predicate_count: 1,
        reorder_safe: true,
        input: input_schema,
        predicate: PhysicalExpr {
            return_type: VeinDataType::Boolean,
            kind: ExprKind::Binary {
                op: BinaryExprOp::Equal,
                left: Box::new(PhysicalExpr {
                    return_type: VeinDataType::Int64,
                    kind: ExprKind::Column { index: 0 },
                }),
                right: Box::new(PhysicalExpr {
                    return_type: VeinDataType::Int64,
                    kind: ExprKind::Literal(LogicalLiteral::Int64(4)),
                }),
            },
        },
    };
    let pushdown = ScanPredicate {
        predicate_count: 1,
        estimated_pass_fraction: Some(0.5),
        stages: vec![stage],
        statistics: Vec::new(),
    };
    let projected = VeinSchema::new(vec![Arc::clone(&key), Arc::clone(&value)]);
    let kernels: Arc<dyn ExpressionKernelProvider> =
        Arc::new(ExpressionKernelRegistry::with_builtins());
    let pipeline = EagerPredicatePipeline::build(
        Some(&pushdown), &[key, value], &projected, &RuntimeFilterSet::empty(),
        &Arc::new(FunctionRegistry::new()), &kernels, true,
        Arc::new(ScanPredicateMetrics::default()),
    ).expect("compile eager predicate");

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("value", DataType::Int64, false),
    ]));
    let key_array: ArrayRef = Arc::new(Int64Array::from(vec![Some(4), Some(5), None, Some(4)]));
    let value_array: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30, 40]));
    let batch = RecordBatch::try_new(schema, vec![Arc::clone(&key_array), Arc::clone(&value_array)])
        .expect("input batch");
    let filtered = pipeline.apply(from_record_batch(batch).expect("view")).expect("filter");

    assert_eq!(filtered.num_rows(), 2);
    assert!(Arc::ptr_eq(
        &value_array,
        filtered.source_arrays_for_column(1).expect("value arrays").first().unwrap(),
    ));
    let values = (0..filtered.num_rows()).map(|row| {
        let (array, index) = filtered.resolve(1, row).unwrap().unwrap();
        array.as_any().downcast_ref::<Int64Array>().unwrap().value(index)
    }).collect::<Vec<_>>();
    assert_eq!(values, [10, 40]);
}
