use arrow::array::Array;
use error::{Result, VeinError};

use crate::{AggregateOperation, FunctionInput};

use super::{number::AggregateNumber, numeric::NumericAccumulator};

pub(super) fn update_values<T, A, V>(
    states: &mut [NumericAccumulator<T>],
    input: FunctionInput<'_>,
    groups: &[usize],
    operation: &AggregateOperation,
    value: V,
) -> Result<()>
where
    T: AggregateNumber,
    A: Array + 'static,
    V: FnMut(&A, usize) -> Result<T>,
{
    if groups.is_empty() { return Ok(()); }
    match operation {
        AggregateOperation::Sum => update_values_with(states, input, groups, value,
                                                      |state, value| state.update_sum(value)),
        AggregateOperation::Avg => update_values_with(states, input, groups, value,
                                                      |state, value| state.update_avg(value)),
        AggregateOperation::Min => update_values_with(states, input, groups, value,
                                                      |state, value| {
                                                          state.update_min(value);
                                                          Ok(())
                                                      }),
        AggregateOperation::Max => update_values_with(states, input, groups, value,
                                                      |state, value| {
                                                          state.update_max(value);
                                                          Ok(())
                                                      }),
        other => Err(VeinError::internal(format!("unsupported numeric aggregate {other:?}"))),
    }
}

fn update_values_with<T, A, V, U>(
    states: &mut [NumericAccumulator<T>],
    input: FunctionInput<'_>,
    groups: &[usize],
    mut value: V,
    mut update: U,
) -> Result<()>
where
    T: AggregateNumber,
    A: Array + 'static,
    V: FnMut(&A, usize) -> Result<T>,
    U: FnMut(&mut NumericAccumulator<T>, Option<T>) -> Result<()>,
{
    let mut start = 0;
    while start < groups.len() {
        let segment = input.segment(start, groups.len() - start)?;
        if let Some(array) = segment.array() {
            let array = array.as_any().downcast_ref::<A>().ok_or_else(|| {
                VeinError::internal("aggregate Arrow array type differs from its bound type")
            })?;
            for local in 0..segment.len() {
                let row = if segment.is_scalar() { 0 } else { local };
                let value = if array.is_null(row) { None } else { Some(value(array, row)?) };
                let group = groups[start + local];
                let state = states.get_mut(group)
                    .ok_or_else(|| VeinError::internal("aggregate group ID is out of bounds"))?;
                update(state, value)?;
            }
        } else {
            for &group in &groups[start..start + segment.len()] {
                states.get(group)
                    .ok_or_else(|| VeinError::internal("aggregate group ID is out of bounds"))?;
            }
        }
        start += segment.len();
    }
    Ok(())
}
