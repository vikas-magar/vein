use common::time::Instant;

use common::Result;
use error::VeinError;
use hashbrown::HashTable;
mod resolve_rows;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct GroupIndexEntry {
    pub(super) hash: u64,
    pub(super) slot: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProbeResolution {
    Match(usize),
    Retry,
    Insert(usize),
}

#[derive(Clone, Copy, Default)]
pub(super) struct GroupIndexMetrics {
    pub(super) candidate_checks: u64,
    pub(super) reserve_ns: u64,
    pub(super) capacity_growth_events: u64,
    pub(super) entries_at_capacity_growth: u64,
    pub(super) capacity: usize,
    /// Time through hashbrown entry resolution, including the caller's key resolver.
    pub(super) entries_ns: u64,
}

/// Safe SwissTable-backed scalar probe baseline.
///
/// Arrow key arrays stay borrowed by the caller. This index retains only the
/// full hash and the aggregate's group slot; key equality is delegated to the
/// caller and runs only for entries with a matching hash fingerprint.
pub(super) struct GroupIndex {
    entries: HashTable<GroupIndexEntry>,
}

impl Default for GroupIndex {
    fn default() -> Self {
        Self {
            entries: HashTable::new(),
        }
    }
}

impl GroupIndex {
    pub(super) fn find(
        &self,
        hash: u64,
        mut matches: impl FnMut(GroupIndexEntry) -> bool,
    ) -> Option<GroupIndexEntry> {
        self.entries
            .find(hash, |entry| entry.hash == hash && matches(*entry))
            .copied()
    }

    #[cfg(test)]
    pub(super) fn resolve_rows(
        &mut self,
        hashes: &[u64],
        group_slots: &mut Vec<usize>,
        resolve: impl FnMut(usize, Option<usize>) -> Result<ProbeResolution>,
    ) -> Result<GroupIndexMetrics> {
        self.resolve_rows_with_metrics(hashes, group_slots, true, resolve)
    }

    pub(super) fn insert_unique(&mut self, entry: GroupIndexEntry) -> Result<()> {
        self.reserve(1)?;
        self.insert_reserved(entry);
        Ok(())
    }

    /// Reserves table space using an upper bound on newly discovered groups.
    pub(super) fn reserve(&mut self, additional: usize) -> Result<u64> {
        let started = Instant::now();
        self.entries
            .try_reserve(additional, |existing| existing.hash)
            .map_err(|error| {
                VeinError::internal(format!("cannot grow aggregate group index: {error}"))
            })?;
        Ok(started.elapsed().as_nanos() as u64)
    }

    /// Inserts after `reserve` has secured capacity for the current batch.
    fn insert_reserved(&mut self, entry: GroupIndexEntry) {
        self.entries
            .insert_unique(entry.hash, entry, |existing| existing.hash);
    }

    /// Removes one entry when the aggregate cannot finish committing its batch.
    pub(super) fn remove(&mut self, hash: u64, slot: usize) -> bool {
        match self
            .entries
            .find_entry(hash, |entry| entry.hash == hash && entry.slot == slot)
        {
            Ok(entry) => {
                entry.remove();
                true
            }
            Err(_) => false,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests;
