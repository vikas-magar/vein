//! Cost-based choice between Parquet late materialization and eager selection.

use std::ops::Range;

use common::Result;
use common::protocol::ScanPredicate;
use error::VeinError;
use parquet::arrow::arrow_reader::RowGroupSelection;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescriptor;

use crate::scan::parquet::projection::ScanProjection;

mod cost;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PredicateReadStrategy {
    LateMaterialized,
    EagerSelection,
}

pub(super) fn choose(
    metadata: &ParquetMetaData,
    schema: &SchemaDescriptor,
    projection: &ScanProjection,
    predicate: Option<&ScanPredicate>,
    has_runtime_row_filters: bool,
    assigned: Range<usize>,
    selected: Option<&[RowGroupSelection]>,
) -> Result<PredicateReadStrategy> {
    if let Some(strategy) = forced_strategy()? { return Ok(strategy); }
    if has_runtime_row_filters {
        return Ok(PredicateReadStrategy::LateMaterialized);
    }
    let Some(pass_fraction) = predicate.and_then(|predicate| predicate.estimated_pass_fraction)
        .filter(|fraction| fraction.is_finite() && (0.0..=1.0).contains(fraction))
    else {
        return Ok(PredicateReadStrategy::LateMaterialized);
    };
    let Some(selected_fraction) =
        cost::selected_row_fraction(metadata, assigned.clone(), selected)
    else {
        return Ok(PredicateReadStrategy::LateMaterialized);
    };
    let Some(pass_fraction) = cost::conditional_pass_fraction(pass_fraction, selected_fraction)
    else {
        return Ok(PredicateReadStrategy::LateMaterialized);
    };
    if projection.predicate_roots.is_empty() || projection.output_roots.is_empty() {
        return Ok(PredicateReadStrategy::LateMaterialized);
    }

    let filters = cost::estimate(metadata, schema, assigned.clone(), selected, &projection.predicate_roots);
    let output = cost::estimate(metadata, schema, assigned.clone(), selected, &projection.output_roots);
    let union = cost::estimate(metadata, schema, assigned, selected, &projection.read_roots);
    let (Some(filters), Some(output), Some(union)) = (filters, output, union) else {
        return Ok(PredicateReadStrategy::LateMaterialized);
    };
    let Some(late) = filters.plus(output.weighted_decode(pass_fraction)) else {
        return Err(VeinError::internal("Parquet scan cost estimate overflow"));
    };
    Ok(if cost::eager_is_better(union, late) {
        PredicateReadStrategy::EagerSelection
    } else {
        PredicateReadStrategy::LateMaterialized
    })
}

fn forced_strategy() -> Result<Option<PredicateReadStrategy>> {
    match std::env::var("VEIN_PARQUET_FILTER_STRATEGY") {
        Ok(value) if value == "auto" => Ok(None),
        Ok(value) if value == "eager" => Ok(Some(PredicateReadStrategy::EagerSelection)),
        Ok(value) if value == "late" || value == "row-filter" => {
            Ok(Some(PredicateReadStrategy::LateMaterialized))
        }
        Ok(_) => Err(VeinError::invalid_input(
            "VEIN_PARQUET_FILTER_STRATEGY must be auto, eager, or late",
        )),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(VeinError::invalid_input(
            "Parquet filter strategy must be UTF-8",
        )),
    }
}

#[cfg(test)]
#[path = "strategy_tests.rs"]
mod tests;
