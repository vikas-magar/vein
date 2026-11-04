//! Built-in aggregate implementations registered beside their signatures.

mod state;

use error::{Result, VeinError};
use types::VeinDataType;

use super::{AggregateAccumulator, AggregateDecomposition, AggregateFunction, AggregateMultiplicity, AggregateOperation};

/// Runtime implementation for a built-in aggregate identity.
#[derive(Clone)]
pub(super) struct BuiltinAggregate {
    operation: AggregateOperation,
}

impl BuiltinAggregate {
    pub(super) const fn new(operation: AggregateOperation) -> Self {
        Self { operation }
    }
}

impl AggregateFunction for BuiltinAggregate {
    fn return_type(&self, argument_types: &[VeinDataType]) -> Result<VeinDataType> {
        if self.operation == AggregateOperation::Count {
            return Ok(VeinDataType::Int64);
        }
        let [argument] = argument_types else {
            return Err(VeinError::planning(
                "aggregate requires exactly one argument",
                None,
            ));
        };
        if self.operation == AggregateOperation::SingleValue {
            return Ok(argument.clone());
        }
        let input = argument.clone();
        let fallback = if self.operation == AggregateOperation::Avg {
            types::VeinDataType::Float64
        } else {
            input.clone()
        };
        Ok(types::aggregate_return_type(
            self.operation.name(),
            Some(&input),
            fallback,
        ))
    }

    fn partial_decomposition(
        &self,
        argument_types: &[VeinDataType],
        result_type: &VeinDataType,
    ) -> Option<AggregateDecomposition> {
        if self.operation == AggregateOperation::Count
            && result_type == &VeinDataType::Int64
        {
            return Some(AggregateDecomposition {
                partial_function: "count".into(),
                partial_result_type: VeinDataType::Int64,
                combine_function: "sum".into(),
                combine_result_type: VeinDataType::Int64,
                multiplicity: AggregateMultiplicity::Linear,
            });
        }
        let [VeinDataType::Decimal128(_, scale)] = argument_types else { return None };
        if self.operation != AggregateOperation::Sum
            || self.return_type(argument_types).ok().as_ref() != Some(result_type)
        {
            return None;
        }
        let wide = VeinDataType::Decimal256(76, *scale);
        Some(AggregateDecomposition {
            partial_function: "sum".into(),
            partial_result_type: wide.clone(),
            combine_function: "sum".into(),
            combine_result_type: wide,
            multiplicity: AggregateMultiplicity::Linear,
        })
    }

    fn accepts_result_type(
        &self,
        argument_types: &[VeinDataType],
        result_type: &VeinDataType,
    ) -> Result<bool> {
        let inferred = self.return_type(argument_types)?;
        if &inferred == result_type {
            return Ok(true);
        }
        Ok(self.partial_decomposition(argument_types, &inferred)
            .is_some_and(|decomposition| &decomposition.partial_result_type == result_type))
    }

    fn create_accumulator(
        &self,
        argument_types: &[VeinDataType],
        result_type: &VeinDataType,
    ) -> Result<Box<dyn AggregateAccumulator>> {
        Ok(Box::new(state::BuiltinAccumulator::new(
            self.operation.clone(),
            argument_types,
            result_type,
        )?))
    }
}
