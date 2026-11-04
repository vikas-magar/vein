//! Prepared expression inputs over the existing extensible evaluator.
use super::*;
use common::protocol::ExprKind;
use std::collections::HashMap;
mod predicate;

#[cfg(test)]
mod tests;

/// Owns the expression tree so prepared literal identities remain stable.
/// Only explicitly opted-in kernels are prepared; functions remain runtime calls.
pub struct PreparedExpressionEvaluator {
    expression: Arc<PhysicalExpr>,
    kernels: Arc<dyn ExpressionKernelProvider>,
    functions: Arc<FunctionRegistry>,
    constants: HashMap<usize, ExpressionValue>,
    predicate: Option<Box<dyn predicate::PreparedPredicate>>,
}

impl PreparedExpressionEvaluator {
    /// Prepares input-independent literals without surfacing errors in unused branches.
    pub fn new(expression: PhysicalExpr, kernels: Arc<dyn ExpressionKernelProvider>,
               functions: Arc<FunctionRegistry>) -> Self {
        let expression = Arc::new(expression);
        let mut constants = HashMap::new();
        collect(&expression, kernels.as_ref(), &mut constants);
        let predicate = predicate::compile(&expression, kernels.as_ref(), &constants);
        Self { expression, kernels, functions, constants, predicate }
    }

    /// Evaluates using original kernel dispatch and retained input ownership.
    pub fn evaluate(&self, input: &Arc<DataChunkView>) -> Result<ExpressionValue> {
        evaluate_inner(&self.expression, input, self.kernels.as_ref(),
                       self.functions.as_ref(), Some(&self.constants))
    }

    fn evaluate_subexpression(
        &self,
        expression: &PhysicalExpr,
        input: &Arc<DataChunkView>,
        constants: &HashMap<usize, ExpressionValue>,
    ) -> Result<ExpressionValue> {
        evaluate_inner(expression, input, self.kernels.as_ref(), self.functions.as_ref(), Some(constants))
    }

    /// Produces the source reader's Boolean mask using the canonical conversion.
    pub fn evaluate_boolean(&self, input: &Arc<DataChunkView>) -> Result<BooleanArray> {
        if let Some(predicate) = &self.predicate
            && let Some(result) = predicate.evaluate(input, self)? { return Ok(result); }
        super::predicate::evaluate_boolean(self.evaluate(input)?, input.num_rows())
    }
}

fn collect(expression: &PhysicalExpr, kernels: &dyn ExpressionKernelProvider,
           constants: &mut HashMap<usize, ExpressionValue>) {
    match &expression.kind {
        ExprKind::Literal(_) => {
            if let Some(Ok(value)) = kernels.kernel(ExpressionNodeKind::Literal)
                .and_then(|kernel| kernel.prepare_constant(expression)) {
                constants.insert(expression as *const PhysicalExpr as usize, value);
            }
        }
        _ => {}
    }
    for child in children(expression) { collect(child, kernels, constants); }
}

fn copy_prepared_constants(
    source: &PhysicalExpr,
    target: &PhysicalExpr,
    constants: &HashMap<usize, ExpressionValue>,
    copied: &mut HashMap<usize, ExpressionValue>,
) {
    if matches!(source.kind, ExprKind::Literal(_))
        && let Some(value) = constants.get(&(source as *const PhysicalExpr as usize)) {
        copied.insert(target as *const PhysicalExpr as usize, value.clone());
    }
    for (source, target) in children(source).into_iter().zip(children(target)) {
        copy_prepared_constants(source, target, constants, copied);
    }
}

fn children(expression: &PhysicalExpr) -> Vec<&PhysicalExpr> {
    match &expression.kind {
        ExprKind::Binary { left, right, .. } => vec![left, right],
        ExprKind::Cast { expr, .. } | ExprKind::Unary { expr, .. } => vec![expr],
        ExprKind::InList { expr, candidates, .. } => std::iter::once(expr.as_ref())
            .chain(candidates.iter()).collect(),
        ExprKind::Like { expr, pattern, .. } => vec![expr, pattern],
        ExprKind::Case { when_then, else_expr } => when_then.iter()
            .flat_map(|(when, then)| [when, then])
            .chain(else_expr.iter().map(|expr| expr.as_ref())).collect(),
        ExprKind::Call { args, .. } => args.iter().collect(),
        ExprKind::Column { .. } | ExprKind::Literal(_) => Vec::new(),
    }
}
