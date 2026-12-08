use error::{Result, VeinError};

use crate::AggregateOperation;

use super::number::AggregateNumber;

#[derive(Clone)]
pub(super) struct NumericAccumulator<T> {
    pub(super) operation: AggregateOperation,
    pub(super) value: Option<T>,
    pub(super) count: i64,
    pub(super) scale: i8,
    pub(super) decimal_precision_limit: Option<T>,
}

impl<T: AggregateNumber> NumericAccumulator<T> {
    pub(super) fn new(operation: AggregateOperation, scale: i8, decimal_precision_limit: Option<T>) -> Self {
        Self { operation, value: None, count: 0, scale, decimal_precision_limit }
    }

    pub(super) fn update_sum(&mut self, value: Option<T>) -> Result<()> {
        if let Some(value) = value { self.add(value, "SUM")?; }
        Ok(())
    }

    pub(super) fn update_avg(&mut self, value: Option<T>) -> Result<()> {
        let Some(value) = value else { return Ok(()) };
        self.add(value, "AVG")?;
        self.count = self.count.checked_add(1)
            .ok_or_else(|| VeinError::internal("AVG count overflow"))?;
        Ok(())
    }

    pub(super) fn update_min(&mut self, value: Option<T>) {
        if let Some(value) = value { self.value = Some(self.value.map_or(value, |v| v.minimum(value))); }
    }

    pub(super) fn update_max(&mut self, value: Option<T>) {
        if let Some(value) = value { self.value = Some(self.value.map_or(value, |v| v.maximum(value))); }
    }

    fn add(&mut self, value: T, operation: &str) -> Result<()> {
        self.value = Some(match self.value {
            Some(current) => current.checked_add(value, self.decimal_precision_limit)
                .ok_or_else(|| VeinError::internal(format!("overflow while computing {operation}")))?,
            None => value,
        });
        Ok(())
    }

    pub(super) fn merge(&mut self, other: &Self) -> Result<()> {
        if self.operation != other.operation || self.scale != other.scale
            || self.decimal_precision_limit != other.decimal_precision_limit
        {
            return Err(VeinError::internal("incompatible numeric aggregate states"));
        }
        let value = match (self.operation.clone(), self.value, other.value) {
            (_, current, None) => current,
            (_, None, incoming) => incoming,
            (AggregateOperation::Sum | AggregateOperation::Avg, Some(left), Some(right)) => {
                Some(left.checked_add(right, self.decimal_precision_limit)
                    .ok_or_else(|| VeinError::internal(format!(
                        "overflow while combining {}", self.operation.name()
                    )))?)
            }
            (AggregateOperation::Min, Some(left), Some(right)) => Some(left.minimum(right)),
            (AggregateOperation::Max, Some(left), Some(right)) => Some(left.maximum(right)),
            _ => return Err(VeinError::internal("invalid numeric aggregate state")),
        };
        let count = if self.operation == AggregateOperation::Avg {
            self.count.checked_add(other.count)
                .ok_or_else(|| VeinError::internal("AVG count overflow while combining"))?
        } else {
            self.count
        };
        self.value = value;
        self.count = count;
        Ok(())
    }
}
