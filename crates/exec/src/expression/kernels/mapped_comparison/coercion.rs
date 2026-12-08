use crate::expression::value::ExpressionValue;
use common::Result;
use types::{VeinDataType, coercion::unify_types};

/// Applies the binder's common-type rules to predicates assembled after binding.
pub(super) fn align(
    left: &ExpressionValue,
    right: &ExpressionValue,
    rows: usize,
) -> Result<(Option<ExpressionValue>, Option<ExpressionValue>)> {
    if left.data_type() == right.data_type() {
        return Ok((None, None));
    }
    let left_type = VeinDataType::try_from(left.data_type())?;
    let right_type = VeinDataType::try_from(right.data_type())?;
    let common = unify_types(&left_type, &right_type)?;
    let left = (left_type != common)
        .then(|| super::super::mapped_cast::evaluate(left, &common, rows))
        .transpose()?;
    let right = (right_type != common)
        .then(|| super::super::mapped_cast::evaluate(right, &common, rows))
        .transpose()?;
    Ok((left, right))
}
