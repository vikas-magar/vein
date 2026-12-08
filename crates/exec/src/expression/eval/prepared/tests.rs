use super::*;
use arrow::array::{ArrayRef, Int64Array};
use std::sync::atomic::{AtomicUsize, Ordering};
use types::{LogicalLiteral, VeinDataType};

fn literal() -> PhysicalExpr {
    PhysicalExpr { return_type: VeinDataType::Int64, kind: ExprKind::Literal(LogicalLiteral::Int64(7)) }
}

fn input() -> Arc<DataChunkView> {
    Arc::new(crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
    ]))
}

#[test]
fn prepared_literals_reuse_the_same_scalar_owner_across_batches() {
    let prepared = PreparedExpressionEvaluator::new(literal(),
        Arc::new(ExpressionKernelRegistry::with_builtins()), Arc::new(FunctionRegistry::new()));
    let first = prepared.evaluate(&input()).unwrap();
    let second = prepared.evaluate(&input()).unwrap();
    assert!(Arc::ptr_eq(first.array().unwrap(), second.array().unwrap()));
    assert_eq!(prepared.constants.len(), 1);
}

#[test]
fn replacement_kernel_without_preparation_runs_for_every_batch() {
    let calls = Arc::new(AtomicUsize::new(0));
    let captured = Arc::clone(&calls);
    let mut registry = ExpressionKernelRegistry::with_builtins();
    registry.replace(Arc::new(ExpressionKernelFn::new(ExpressionNodeKind::Literal,
        move |_: &PhysicalExpr, _: &dyn ExpressionEvaluationContext| {
            let value = captured.fetch_add(1, Ordering::Relaxed) as i64;
            Ok(ExpressionValue::Scalar(Arc::new(Int64Array::from(vec![value]))))
        })));
    let prepared = PreparedExpressionEvaluator::new(literal(), Arc::new(registry),
        Arc::new(FunctionRegistry::new()));
    assert!(prepared.constants.is_empty());
    prepared.evaluate(&input()).unwrap();
    prepared.evaluate(&input()).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn preparation_errors_are_deferred_until_the_expression_is_evaluated() {
    fn fail(_: &PhysicalExpr) -> Result<ExpressionValue> { Err(VeinError::internal("deferred")) }
    let mut registry = ExpressionKernelRegistry::with_builtins();
    registry.replace(Arc::new(ExpressionKernelFn::new(ExpressionNodeKind::Literal,
        |expr: &PhysicalExpr, _: &dyn ExpressionEvaluationContext| fail(expr))
        .with_constant_preparation(fail)));
    let prepared = PreparedExpressionEvaluator::new(literal(), Arc::new(registry),
        Arc::new(FunctionRegistry::new()));
    assert!(prepared.constants.is_empty());
    assert!(prepared.evaluate(&input()).is_err());
}
