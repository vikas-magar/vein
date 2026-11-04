use super::*;
use arrow::array::{Date32Array, Int64Array, StringArray};
use types::{LogicalLiteral, VeinDataType};

fn comparison(op: BinaryExprOp) -> PhysicalExpr {
    PhysicalExpr {
        return_type: VeinDataType::Boolean,
        kind: ExprKind::Binary {
            op,
            left: Box::new(PhysicalExpr {
                return_type: VeinDataType::Int64,
                kind: ExprKind::Column { index: 0 },
            }),
            right: Box::new(PhysicalExpr {
                return_type: VeinDataType::Int64,
                kind: ExprKind::Literal(LogicalLiteral::Int64(7)),
            }),
        },
    }
}

fn evaluator(expression: PhysicalExpr) -> PreparedExpressionEvaluator {
    PreparedExpressionEvaluator::new(expression,
                                     Arc::new(ExpressionKernelRegistry::with_builtins()),
                                     Arc::new(FunctionRegistry::new()))
}

#[test]
fn nullable_comparisons_and_boolean_trees_match_canonical_evaluation() {
    let input = Arc::new(crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from(vec![Some(6), None, Some(7), Some(8)])),
    ]));
    for op in [BinaryExprOp::Equal, BinaryExprOp::NotEqual, BinaryExprOp::Less,
        BinaryExprOp::LessEqual, BinaryExprOp::Greater, BinaryExprOp::GreaterEqual] {
        let prepared = evaluator(comparison(op));
        assert!(prepared.predicate.is_some());
        let expected = crate::expression::eval::predicate::evaluate_boolean(
            prepared.evaluate(&input).unwrap(), input.num_rows()).unwrap();
        assert_eq!(prepared.evaluate_boolean(&input).unwrap(), expected);
    }
    for op in [BinaryExprOp::And, BinaryExprOp::Or] {
        let prepared = evaluator(PhysicalExpr {
            return_type: VeinDataType::Boolean,
            kind: ExprKind::Binary {
                op,
                left: Box::new(comparison(BinaryExprOp::Less)),
                right: Box::new(comparison(BinaryExprOp::Greater)),
            },
        });
        let expected = crate::expression::eval::predicate::evaluate_boolean(
            prepared.evaluate(&input).unwrap(), input.num_rows()).unwrap();
        assert_eq!(prepared.evaluate_boolean(&input).unwrap(), expected);
    }
}

#[test]
fn unexpected_source_types_are_rejected() {
    let input = Arc::new(crate::pipeline::test_support::dense_view(vec![
        Arc::new(Date32Array::from(vec![7, 8])),
    ]));
    assert!(evaluator(comparison(BinaryExprOp::Equal)).evaluate_boolean(&input).is_err());
}

#[test]
fn custom_binary_kernel_remains_authoritative() {
    let mut registry = ExpressionKernelRegistry::with_builtins();
    registry.replace(Arc::new(ExpressionKernelFn::new(ExpressionNodeKind::Binary,
                                                      |_: &PhysicalExpr, context: &dyn ExpressionEvaluationContext| {
                                                          Ok(ExpressionValue::Array(Arc::new(BooleanArray::from(
                                                              vec![true; context.input().num_rows()]))))
                                                      })));
    let prepared = PreparedExpressionEvaluator::new(comparison(BinaryExprOp::Equal),
                                                    Arc::new(registry), Arc::new(FunctionRegistry::new()));
    assert!(prepared.predicate.is_none());
}

#[test]
fn supported_comparison_is_prepared_beside_a_canonical_in_list() {
    let in_list = PhysicalExpr {
        return_type: VeinDataType::Boolean,
        kind: ExprKind::InList {
            expr: Box::new(PhysicalExpr {
                return_type: VeinDataType::Utf8,
                kind: ExprKind::Column { index: 1 },
            }),
            candidates: vec![
                PhysicalExpr {
                    return_type: VeinDataType::Utf8,
                    kind: ExprKind::Literal(LogicalLiteral::String("MAIL".into()))
                },
                PhysicalExpr {
                    return_type: VeinDataType::Utf8,
                    kind: ExprKind::Literal(LogicalLiteral::String("SHIP".into()))
                },
            ],
            negated: false,
        },
    };
    let input = Arc::new(crate::pipeline::test_support::dense_view(vec![
        Arc::new(Int64Array::from(vec![Some(6), Some(6), Some(8), None])),
        Arc::new(StringArray::from(vec![Some("MAIL"), Some("RAIL"), Some("SHIP"), Some("MAIL")])),
    ]));
    for op in [BinaryExprOp::And, BinaryExprOp::Or] {
        let expression = PhysicalExpr {
            return_type: VeinDataType::Boolean,
            kind: ExprKind::Binary {
                op,
                left: Box::new(comparison(BinaryExprOp::Less)),
                right: Box::new(in_list.clone()),
            },
        };
        let prepared = evaluator(expression);
        assert!(prepared.predicate.is_some());
        let expected = crate::expression::eval::predicate::evaluate_boolean(
            prepared.evaluate(&input).unwrap(), input.num_rows()).unwrap();
        assert_eq!(prepared.evaluate_boolean(&input).unwrap(), expected);
    }
}
