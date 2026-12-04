use std::collections::HashMap;
use std::ops::Range;

use parquet::arrow::arrow_reader::{RowGroupSelection, RowSelection};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::SchemaDescriptor;

#[derive(Clone, Copy, Default)]
pub(super) struct DataCost {
    pub(super) compressed: u64,
    pub(super) uncompressed: u64,
}

pub(super) fn selected_row_fraction(
    metadata: &ParquetMetaData,
    assigned: Range<usize>,
    selected: Option<&[RowGroupSelection]>,
) -> Option<f64> {
    let by_group = if let Some(selections) = selected {
        let mut by_group = HashMap::with_capacity(selections.len());
        for selection in selections {
            if by_group.insert(selection.row_group_index(), selection).is_some() {
                return None;
            }
        }
        Some(by_group)
    } else {
        None
    };
    let mut total_rows = 0u128;
    let mut retained_rows = 0u128;
    for index in assigned {
        let rows = u128::try_from(metadata.row_groups().get(index)?.num_rows()).ok()?;
        total_rows = total_rows.checked_add(rows)?;
        let Some(selection) = by_group.as_ref().and_then(|groups| groups.get(&index)) else {
            if by_group.is_none() { retained_rows = retained_rows.checked_add(rows)?; }
            continue;
        };
        let count = selection.selection().map_or_else(
            || usize::try_from(rows).ok(),
            |selection| Some(selection.row_count()),
        )?;
        let count = u128::try_from(count).ok()?;
        if count > rows { return None; }
        retained_rows = retained_rows.checked_add(count)?;
    }
    (total_rows > 0).then_some(retained_rows as f64 / total_rows as f64)
}

pub(super) fn conditional_pass_fraction(pass: f64, selected: f64) -> Option<f64> {
    (pass.is_finite()
        && selected.is_finite()
        && (0.0..=1.0).contains(&pass)
        && selected > 0.0
        && selected <= 1.0
        && pass <= selected)
        .then_some(pass / selected)
}

impl DataCost {
    pub(super) fn plus(self, other: Self) -> Option<Self> {
        Some(Self {
            compressed: self.compressed.checked_add(other.compressed)?,
            uncompressed: self.uncompressed.checked_add(other.uncompressed)?,
        })
    }

    pub(super) fn weighted_decode(self, fraction: f64) -> Self {
        Self {
            compressed: self.compressed,
            uncompressed: (self.uncompressed as f64 * fraction).ceil() as u64,
        }
    }
}

pub(super) fn estimate(
    metadata: &ParquetMetaData,
    schema: &SchemaDescriptor,
    assigned: Range<usize>,
    selected: Option<&[RowGroupSelection]>,
    roots: &[usize],
) -> Option<DataCost> {
    let mut total = DataCost::default();
    if let Some(selected) = selected {
        for selection in selected {
            add_row_group(metadata, schema, selection.row_group_index(), Some(selection), roots, &mut total)?;
        }
    } else {
        let count = metadata.num_row_groups();
        for index in assigned.start.min(count)..assigned.end.min(count) {
            add_row_group(metadata, schema, index, None, roots, &mut total)?;
        }
    }
    Some(total)
}

fn add_row_group(
    metadata: &ParquetMetaData,
    schema: &SchemaDescriptor,
    group: usize,
    selection: Option<&RowGroupSelection>,
    roots: &[usize],
    total: &mut DataCost,
) -> Option<()> {
    let page_index = metadata.page_index();
    for (leaf, chunk) in metadata.row_group(group).columns().iter().enumerate() {
        if roots.binary_search(&schema.get_column_root_idx(leaf)).is_err() { continue; }
        let pages = selection.and_then(|s| s.page_locations(leaf)).or_else(|| {
            page_index.and_then(|index| index.offset_index(group, leaf))
                .map(|index| index.page_locations().as_slice())
        });
        let chunk_cost = chunk_cost(
            chunk.compressed_size(),
            chunk.uncompressed_size(),
            selection.and_then(RowGroupSelection::selection),
            pages,
        );
        total.compressed = total.compressed.checked_add(chunk_cost.compressed)?;
        total.uncompressed = total.uncompressed.checked_add(chunk_cost.uncompressed)?;
    }
    Some(())
}

fn chunk_cost(
    compressed: i64,
    uncompressed: i64,
    rows: Option<&RowSelection>,
    pages: Option<&[PageLocation]>,
) -> DataCost {
    let full_compressed = u64::try_from(compressed).unwrap_or(0);
    let full_uncompressed = u64::try_from(uncompressed).unwrap_or(0);
    let selected_compressed = selected_page_bytes(full_compressed, rows, pages);
    DataCost {
        compressed: selected_compressed,
        uncompressed: proportional_bytes(full_uncompressed, selected_compressed, full_compressed),
    }
}

pub(super) fn selected_page_bytes(
    full_chunk_bytes: u64,
    rows: Option<&RowSelection>,
    pages: Option<&[PageLocation]>,
) -> u64 {
    let (Some(rows), Some(pages)) = (rows, pages) else { return full_chunk_bytes };
    if pages.is_empty() { return full_chunk_bytes; }
    let Some(all_pages) = page_bytes(pages) else { return full_chunk_bytes };
    let Some(selected_pages) = rows.scan_ranges(pages).iter().try_fold(0u64, |sum, range| {
        sum.checked_add(range.end.saturating_sub(range.start))
    }) else { return full_chunk_bytes };
    full_chunk_bytes.saturating_sub(all_pages)
        .saturating_add(selected_pages)
        .min(full_chunk_bytes)
}

fn page_bytes(pages: &[PageLocation]) -> Option<u64> {
    pages.iter().try_fold(0u64, |sum, page| {
        sum.checked_add(u64::try_from(page.compressed_page_size).ok()?)
    })
}

fn proportional_bytes(total: u64, selected: u64, full: u64) -> u64 {
    if full == 0 { return total; }
    let numerator = u128::from(total) * u128::from(selected.min(full));
    let denominator = u128::from(full);
    let rounded = numerator / denominator + u128::from(numerator % denominator != 0);
    u64::try_from(rounded).unwrap_or(total).min(total)
}

pub(super) fn eager_is_better(eager: DataCost, late: DataCost) -> bool {
    let saves_compressed = saves_ten_percent(eager.compressed, late.compressed);
    let saves_uncompressed = saves_ten_percent(eager.uncompressed, late.uncompressed);
    (saves_compressed && eager.uncompressed <= late.uncompressed)
        || (saves_uncompressed && eager.compressed <= late.compressed)
}

fn saves_ten_percent(candidate: u64, baseline: u64) -> bool {
    baseline > 0
        && candidate < baseline
        && u128::from(candidate) * 10 <= u128::from(baseline) * 9
}
