use std::mem::size_of;

use common::Result;
use error::VeinError;

use crate::memory::{MemoryReservation, QueryMemoryTracker};

pub(super) struct PartitionWorkspace {
    pub(super) zero_rows: Vec<usize>,
    pub(super) one_rows: Vec<usize>,
    pub(super) row_limit: usize,
    _reservation: MemoryReservation,
}

impl PartitionWorkspace {
    pub(super) fn new(tracker: &QueryMemoryTracker, row_limit: usize) -> Result<Self> {
        let bytes_per_row = 2 * size_of::<usize>();
        let available = tracker.limit().saturating_sub(tracker.used());
        let budgeted_rows = (available / 4) / bytes_per_row;
        let row_limit = row_limit.min(budgeted_rows.max(1));
        let bytes = row_limit
            .checked_mul(2)
            .and_then(|rows| rows.checked_mul(size_of::<usize>()))
            .ok_or_else(|| VeinError::internal("join partition workspace size overflow"))?;
        let reservation = tracker.reserve(bytes, "join spill partition row indexes")?;
        let mut zero_rows = Vec::new();
        let mut one_rows = Vec::new();
        zero_rows.try_reserve_exact(row_limit).map_err(|error| {
            VeinError::internal(format!("cannot reserve zero partition row indexes: {error}"))
        })?;
        one_rows.try_reserve_exact(row_limit).map_err(|error| {
            VeinError::internal(format!("cannot reserve one partition row indexes: {error}"))
        })?;
        Ok(Self { zero_rows, one_rows, row_limit, _reservation: reservation })
    }

    pub(super) fn clear(&mut self) {
        self.zero_rows.clear();
        self.one_rows.clear();
    }
}
