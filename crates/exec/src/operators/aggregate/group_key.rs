//! Typed Arrow views and hashing for aggregate group keys.
//!
//! Cloned Arrow arrays retain shared buffers; key values are not copied when
//! the aggregation sink keeps a typed view.

use super::*;
use crate::pipeline::DataChunkView;
use common::arrow::SelectionVector;
use std::hash::BuildHasher;

/// A type-resolved Arrow key column. Cloning an array only clones its shared
/// buffers, so the sink can retain this view without copying key values.
#[derive(Clone)]
pub(super) enum GroupKeyColumn {
    Date32(Date32Array),
    Int8(Int8Array),
    Int16(Int16Array),
    Int32(Int32Array),
    Int64(Int64Array),
    UInt8(UInt8Array),
    UInt16(UInt16Array),
    UInt32(UInt32Array),
    UInt64(UInt64Array),
    Decimal128(Decimal128Array),
    Decimal256(Decimal256Array),
    Utf8(StringArray),
    DictionaryUtf8(DictionaryArray<Int32Type>, StringArray),
    /// A source-backed grouping column that retains join row mappings.
    View(view::ViewKeyColumn),
}

mod access;
mod compare;
mod hash;
mod materialize;
mod view;

pub(super) use materialize::key_column;

pub(super) fn hash_single_key_batch<H: BuildHasher>(
    key: &GroupKeyColumn,
    selection: &SelectionVector,
    builder: &H,
    hashes: &mut Vec<u64>,
) -> bool {
    hash::hash_single_key_batch(key, selection, builder, hashes)
}
