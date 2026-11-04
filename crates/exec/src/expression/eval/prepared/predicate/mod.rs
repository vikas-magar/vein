//! Prepared typed predicates over shared Arrow inputs.
use super::*;
use arrow::array::{ArrayRef, Datum, Scalar};
use arrow::datatypes::DataType;
use common::protocol::BinaryExprOp;
use crate::expression::kernels;

#[cfg(test)]
mod tests;

type ComparisonKernel = fn(&dyn Datum, &dyn Datum) -> Result<ArrayRef>;

pub(super) trait PreparedPredicate: Send + Sync {
    fn evaluate(&self, input: &Arc<DataChunkView>, evaluator: &PreparedExpressionEvaluator)
                -> Result<Option<BooleanArray>>;
}

enum Operand { Column(usize, DataType), Literal(ArrayRef) }

impl Operand {
    fn resolve(&self, input: &DataChunkView) -> Result<Option<(ArrayRef, bool)>> {
        match self {
            Self::Column(column, expected) => {
                let Some(array) = input.contiguous_column_slice(*column)? else { return Ok(None) };
                if array.data_type() != expected {
                    return Err(VeinError::internal("prepared predicate input type mismatch"));
                }
                Ok(Some((array, false)))
            }
            Self::Literal(array) => Ok(Some((Arc::clone(array), true))),
        }
    }
}

struct Comparison {
    left: Operand,
    right: Operand,
    kernel: ComparisonKernel,
}

impl PreparedPredicate for Comparison {
    fn evaluate(&self, input: &Arc<DataChunkView>, _: &PreparedExpressionEvaluator)
                -> Result<Option<BooleanArray>> {
        let Some((left, left_scalar)) = self.left.resolve(input)? else { return Ok(None) };
        let Some((right, right_scalar)) = self.right.resolve(input)? else { return Ok(None) };
        let left_constant = left_scalar.then(|| Scalar::new(Arc::clone(&left)));
        let right_constant = right_scalar.then(|| Scalar::new(Arc::clone(&right)));
        let left_datum: &dyn Datum = match &left_constant {
            Some(value) => value,
            None => &left
        };
        let right_datum: &dyn Datum = match &right_constant {
            Some(value) => value,
            None => &right
        };
        let output = (self.kernel)(left_datum, right_datum)?;
        let value = if left_scalar && right_scalar { ExpressionValue::Scalar(output) } else { ExpressionValue::Array(output) };
        super::super::predicate::evaluate_boolean(value, input.num_rows()).map(Some)
    }
}

struct Canonical {
    expression: PhysicalExpr,
    constants: HashMap<usize, ExpressionValue>,
}

impl PreparedPredicate for Canonical {
    fn evaluate(&self, input: &Arc<DataChunkView>, evaluator: &PreparedExpressionEvaluator)
                -> Result<Option<BooleanArray>> {
        let value = evaluator.evaluate_subexpression(&self.expression, input, &self.constants)?;
        super::super::predicate::evaluate_boolean(value, input.num_rows()).map(Some)
    }
}

struct Boolean {
    left: Box<dyn PreparedPredicate>,
    right: Box<dyn PreparedPredicate>,
    and: bool,
}

impl PreparedPredicate for Boolean {
    fn evaluate(&self, input: &Arc<DataChunkView>, evaluator: &PreparedExpressionEvaluator)
                -> Result<Option<BooleanArray>> {
        let Some(left) = self.left.evaluate(input, evaluator)? else { return Ok(None) };
        let Some(right) = self.right.evaluate(input, evaluator)? else { return Ok(None) };
        let result = if self.and { arrow::compute::kernels::boolean::and_kleene(&left, &right) } else { arrow::compute::kernels::boolean::or_kleene(&left, &right) };
        result.map(Some).map_err(|error| VeinError::internal(format!("prepared Boolean predicate: {error}")))
    }
}

pub(super) fn compile(expression: &PhysicalExpr, kernels: &dyn ExpressionKernelProvider,
                      constants: &HashMap<usize, ExpressionValue>) -> Option<Box<dyn PreparedPredicate>> {
    if !scan_enabled(expression, kernels) || expression.return_type != types::VeinDataType::Boolean {
        return None;
    }
    let ExprKind::Binary { op, left, right } = &expression.kind else { return None };
    if matches!(op, BinaryExprOp::And | BinaryExprOp::Or) {
        return Some(Box::new(Boolean {
            left: compile_child(left, kernels, constants),
            right: compile_child(right, kernels, constants),
            and: *op == BinaryExprOp::And,
        }));
    }
    compile_comparison(expression, kernels, constants)
}

fn compile_child(expression: &PhysicalExpr, kernels: &dyn ExpressionKernelProvider,
                 constants: &HashMap<usize, ExpressionValue>) -> Box<dyn PreparedPredicate> {
    if scan_enabled(expression, kernels) && expression.return_type == types::VeinDataType::Boolean
        && let Some(prepared) = compile(expression, kernels, constants) { return prepared; }
    let owned = expression.clone();
    let mut cached = HashMap::new();
    super::copy_prepared_constants(expression, &owned, constants, &mut cached);
    Box::new(Canonical { expression: owned, constants: cached })
}

fn scan_enabled(expression: &PhysicalExpr, kernels: &dyn ExpressionKernelProvider) -> bool {
    kernels.kernel(ExpressionNodeKind::of(expression)).is_some_and(|kernel| kernel.supports_scan_preparation())
}

fn compile_comparison(expression: &PhysicalExpr, kernels: &dyn ExpressionKernelProvider,
                      constants: &HashMap<usize, ExpressionValue>) -> Option<Box<dyn PreparedPredicate>> {
    let ExprKind::Binary { op, left, right } = &expression.kind else { return None };
    let data_type = left.return_type.to_arrow();
    if data_type != right.return_type.to_arrow()
        || !matches!(data_type, DataType::Date32 | DataType::Int32 | DataType::Int64) { return None; }
    let kernel: ComparisonKernel = match op {
        BinaryExprOp::Equal => kernels::eval_cmp_eq,
        BinaryExprOp::NotEqual => kernels::eval_cmp_neq,
        BinaryExprOp::Less => kernels::eval_cmp_lt,
        BinaryExprOp::LessEqual => kernels::eval_cmp_lte,
        BinaryExprOp::Greater => kernels::eval_cmp_gt,
        BinaryExprOp::GreaterEqual => kernels::eval_cmp_gte,
        _ => return None,
    };
    Some(Box::new(Comparison {
        left: operand(left, kernels, constants)?,
        right: operand(right, kernels, constants)?,
        kernel,
    }))
}

fn operand(expression: &PhysicalExpr, kernels: &dyn ExpressionKernelProvider,
           constants: &HashMap<usize, ExpressionValue>) -> Option<Operand> {
    if !scan_enabled(expression, kernels) { return None; }
    match &expression.kind {
        ExprKind::Column { index } => Some(Operand::Column(*index as usize, expression.return_type.to_arrow())),
        ExprKind::Literal(_) => {
            let value = constants.get(&(expression as *const PhysicalExpr as usize))?;
            let array = value.array().ok()?;
            (value.is_scalar() && array.len() == 1 && array.data_type() == &expression.return_type.to_arrow())
                .then(|| Operand::Literal(Arc::clone(array)))
        }
        _ => None,
    }
}
