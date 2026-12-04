//! Schema projection and field-to-Parquet column mapping.

use std::sync::Arc;

use arrow::datatypes::Schema;
use common::Result;
use common::protocol::ScanPredicate;
use error::VeinError;
use exec::runtime::filter::RuntimeFilterSet;
use types::{ResolvedColumnRef, VeinSchema};

#[path = "projection/columns.rs"]
mod columns;
pub(super) use columns::{dictionary_column_indices, dictionary_schema_hint, root_indices};

/// Reader columns and output positions for one projected scan batch.
pub(super) struct ScanProjection {
    /// Union of output and filter roots, retained for scan diagnostics.
    pub(super) read_roots: Vec<usize>,
    /// Source fields aligned with `read_roots` for post-decode evaluation.
    pub(super) read_fields: Vec<ResolvedColumnRef>,
    /// Predicate roots used by the cost-based reader strategy.
    pub(super) predicate_roots: Vec<usize>,
    /// Parquet roots needed in the final output batch, in source order.
    pub(super) output_roots: Vec<usize>,
    /// Output positions in the source-ordered output projection.
    pub(super) output_positions: Vec<usize>,
    /// Output positions when the reader decodes the union projection.
    pub(super) output_positions_in_read: Vec<usize>,
}

/// Resolves narrow predicate inputs separately from the final output projection.
pub(super) fn scan_projection(
    arrow_schema: &Schema,
    projected: &VeinSchema,
    pushdown: Option<&ScanPredicate>,
    runtime_filters: &RuntimeFilterSet,
    path: &str,
) -> Result<ScanProjection> {
    let mut fields = projected.fields.clone();
    let mut predicate_fields = Vec::new();
    if let Some(pushdown) = pushdown {
        for field in pushdown.stages.iter().flat_map(|stage| &stage.input.fields) {
            add_unique_field(&mut fields, field);
            add_unique_field(&mut predicate_fields, field);
        }
    }
    if let Some(binding) = runtime_filters.bind(projected) {
        for field in binding.columns() {
            add_unique_field(&mut fields, field);
            add_unique_field(&mut predicate_fields, field);
        }
    }

    let mut roots = fields.iter().map(|field| {
        root_indices(arrow_schema, std::slice::from_ref(field), path)
            .map(|indices| (indices[0], Arc::clone(field)))
    }).collect::<Result<Vec<_>>>()?;
    roots.sort_unstable_by_key(|(index, _)| *index);
    let read_roots = roots.iter().map(|(index, _)| *index).collect::<Vec<_>>();
    let read_fields = roots.into_iter().map(|(_, field)| field).collect::<Vec<_>>();
    let mut predicate_roots = predicate_fields.iter().map(|field| {
        root_indices(arrow_schema, std::slice::from_ref(field), path)
            .map(|indices| indices[0])
    }).collect::<Result<Vec<_>>>()?;
    predicate_roots.sort_unstable();
    predicate_roots.dedup();

    let projected_roots = projected.fields.iter().map(|field| {
        root_indices(arrow_schema, std::slice::from_ref(field), path)
            .map(|indices| indices[0])
    }).collect::<Result<Vec<_>>>()?;
    let mut output_roots = projected_roots.clone();
    output_roots.sort_unstable();
    output_roots.dedup();
    let output_positions = positions_in_roots(&projected_roots, &output_roots, "output")?;
    let output_positions_in_read = positions_in_roots(&projected_roots, &read_roots, "scan read")?;

    Ok(ScanProjection {
        read_roots,
        read_fields,
        predicate_roots,
        output_roots,
        output_positions,
        output_positions_in_read,
    })
}

fn positions_in_roots(roots: &[usize], projection: &[usize], label: &str) -> Result<Vec<usize>> {
    roots.iter().map(|root| projection.binary_search(root).map_err(|_| {
        VeinError::internal(format!("output column is absent from the {label} projection"))
    })).collect()
}

pub(super) fn read_positions(
    read_fields: &[ResolvedColumnRef],
    fields: &[ResolvedColumnRef],
) -> Result<Vec<usize>> {
    fields.iter().map(|field| read_fields.iter().position(|candidate| candidate.id == field.id)
        .ok_or_else(|| VeinError::internal(format!(
            "predicate column '{}' is absent from the scan read projection", field.name
        )))).collect()
}

fn add_unique_field(fields: &mut Vec<ResolvedColumnRef>, field: &ResolvedColumnRef) {
    if !fields.iter().any(|existing| existing.name == field.name) {
        fields.push(Arc::clone(field));
    }
}
