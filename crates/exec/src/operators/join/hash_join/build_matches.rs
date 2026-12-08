use crate::memory::MemoryReservation;
use crate::operators::join::hash_table::HashTable;
use common::{Result, VeinError};

/// Query-budgeted match bits shared by hash joins and resumable join stages.
pub(crate) struct BuildMatchSet {
    offsets: Vec<usize>,
    row_count: usize,
    words: Vec<u64>,
    memory: Option<MemoryReservation>,
}

impl BuildMatchSet {
    pub(crate) fn new(table: &HashTable) -> Self {
        let mut offsets = Vec::with_capacity(table.chunk_count());
        let mut row_count = 0usize;
        for chunk in 0..table.chunk_count() {
            offsets.push(row_count);
            row_count = row_count.saturating_add(table.build_chunk(chunk as u32).num_rows());
        }
        Self { offsets, row_count, words: Vec::new(), memory: None }
    }

    pub(crate) fn mark(&mut self, table: &HashTable, chunk: u32, row: u32) -> Result<()> {
        self.ensure(table)?;
        let slot = self.slot(chunk, row)?;
        self.words[slot / u64::BITS as usize] |= 1 << (slot % u64::BITS as usize);
        Ok(())
    }

    pub(crate) fn contains(&self, chunk: u32, row: u32) -> Result<bool> {
        let slot = self.slot(chunk, row)?;
        Ok(self.words.get(slot / u64::BITS as usize)
            .is_some_and(|word| word & (1 << (slot % u64::BITS as usize)) != 0))
    }

    pub(crate) fn ensure(&mut self, table: &HashTable) -> Result<()> {
        if !self.words.is_empty() || self.row_count == 0 { return Ok(()); }
        let count = self.row_count.div_ceil(u64::BITS as usize);
        let bytes = count.checked_mul(std::mem::size_of::<u64>())
            .ok_or_else(|| VeinError::internal("outer join bitmap size overflow"))?;
        let mut memory = table.memory_tracker().reserve(bytes, "outer join match bitmap")?;
        let mut words = Vec::new();
        words.try_reserve_exact(count)
            .map_err(|error| VeinError::internal(format!("cannot reserve outer join bitmap: {error}")))?;
        let actual = words.capacity().checked_mul(std::mem::size_of::<u64>())
            .ok_or_else(|| VeinError::internal("outer join bitmap capacity overflow"))?;
        if actual > bytes { memory.grow(actual - bytes, "outer join match bitmap")?; }
        words.resize(count, 0);
        self.words = words;
        self.memory = Some(memory);
        Ok(())
    }

    fn slot(&self, chunk: u32, row: u32) -> Result<usize> {
        let offset = self.offsets.get(chunk as usize)
            .ok_or_else(|| VeinError::internal("outer join match references an unknown build chunk"))?;
        let slot = offset.checked_add(row as usize)
            .ok_or_else(|| VeinError::internal("outer join match slot overflow"))?;
        if slot >= self.row_count { return Err(VeinError::internal("outer join match references an unknown build row")); }
        Ok(slot)
    }
}
