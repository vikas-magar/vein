use super::*;

impl SortOutputCursor {
    pub(super) fn index_rows(&mut self, budget: NonZeroUsize) -> Result<()> {
        let mut work = 0;
        while work < budget.get() && self.input_chunk < self.chunks.len() {
            let Some(view) = self.chunks[self.input_chunk].as_ref() else {
                self.input_chunk += 1;
                self.input_row = 0;
                continue;
            };
            if self.input_row >= view.num_rows() {
                self.input_chunk += 1;
                self.input_row = 0;
                continue;
            }
            let chunk_index = self.input_chunk;
            let row_index = self.input_row;
            let row_count = view.num_rows();
            self.index_row(RowRef {
                chunk: chunk_index,
                row: row_index,
            })?;
            self.input_row += 1;
            work += 1;
            if self.top_n.is_some()
                && self.input_row == row_count
                && self.top_n_references[chunk_index] == 0
            {
                self.ordering.clear_cache();
                self.chunks[chunk_index] = None;
            }
        }
        if self.input_chunk == self.chunks.len() {
            self.prepare_ordering()?;
        }
        Ok(())
    }

    fn index_row(&mut self, row: RowRef) -> Result<()> {
        let Some(heap) = self.top_n.as_ref() else {
            if self.retained_workspace.is_none() {
                self.index_memory.grow(size_of::<RowRef>(), "sort row references")?;
            }
            self.order.push(row);
            return Ok(());
        };
        let reserve_slot = !heap.is_full() && heap.capacity > 0;
        if reserve_slot && self.retained_workspace.is_none() {
            self.index_memory
                .grow(size_of::<RowRef>(), "sort Top-N row references")?;
        }
        let change = {
            let chunks = &self.chunks;
            let ordering = &mut self.ordering;
            let heap = self.top_n.as_mut().expect("Top-N checked above");
            heap.offer(row, &mut |left, right| {
                ordering.compare_rows(chunks, *left, *right)
            })
        };
        let change = match change {
            Ok(change) => change,
            Err(error) => {
                if reserve_slot && self.retained_workspace.is_none() {
                    self.index_memory.shrink(size_of::<RowRef>());
                }
                return Err(error);
            }
        };
        match change {
            TopNChange::Rejected => {
                if reserve_slot && self.retained_workspace.is_none() {
                    self.index_memory.shrink(size_of::<RowRef>());
                }
            }
            TopNChange::Inserted => self.top_n_references[row.chunk] += 1,
            TopNChange::Replaced(previous) => {
                self.top_n_references[row.chunk] += 1;
                self.top_n_references[previous.chunk] -= 1;
                if self.top_n_references[previous.chunk] == 0 && previous.chunk != row.chunk {
                    self.ordering.clear_cache();
                    self.chunks[previous.chunk] = None;
                }
            }
        }
        Ok(())
    }

    fn prepare_ordering(&mut self) -> Result<()> {
        if let Some(heap) = self.top_n.as_mut() {
            self.order = std::mem::take(&mut heap.entries);
        }
        self.scratch_bytes = self
            .order
            .len()
            .checked_mul(size_of::<RowRef>())
            .ok_or_else(|| VeinError::internal("sort merge scratch size overflow"))?;
        if self.retained_workspace.is_none() {
            self.scratch_memory.grow(self.scratch_bytes, "sort merge scratch")?;
        }
        self.sorter = Some(MergeSortCursor::new(std::mem::take(&mut self.order))?);
        self.phase = CursorPhase::Ordering;
        Ok(())
    }
}
