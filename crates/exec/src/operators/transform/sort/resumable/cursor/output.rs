use super::*;

impl SortOutputCursor {
    pub(super) fn order_rows(&mut self, budget: NonZeroUsize) -> Result<()> {
        let done = {
            let chunks = &self.chunks;
            let ordering = &mut self.ordering;
            let sorter = self
                .sorter
                .as_mut()
                .ok_or_else(|| VeinError::internal("sort ordering cursor is missing"))?;
            sorter.advance(budget, &mut |left, right| {
                ordering.compare_rows(chunks, *left, *right)
            })?
        };
        if done {
            let sorter = self
                .sorter
                .take()
                .ok_or_else(|| VeinError::internal("sort ordering completed without a cursor"))?;
            self.order = sorter.into_values();
            self.scratch_memory.shrink(self.scratch_bytes);
            let offset = self.output_offset.min(self.order.len());
            self.output_end = self.output_end.min(self.order.len());
            self.output_offset = offset.min(self.output_end);
            self.phase = CursorPhase::Emitting;
        }
        Ok(())
    }

    pub(super) fn next_batch(&mut self) -> Result<Option<DataChunkView>> {
        if self.output_offset >= self.output_end {
            return Ok(None);
        }
        let end = self
            .output_offset
            .saturating_add(self.config.output_batch_rows().get())
            .min(self.output_end);
        let mut positions = vec![None; self.chunks.len()];
        let mut inputs = Vec::new();
        for (index, view) in self.chunks.iter().enumerate() {
            if let Some(view) = view {
                positions[index] = Some(inputs.len());
                inputs.push(view);
            }
        }
        let rows = self.order[self.output_offset..end]
            .iter()
            .map(|row| {
                let input = positions[row.chunk]
                    .ok_or_else(|| VeinError::internal("sorted row references a released input"))?;
                Ok((input, row.row))
            })
            .collect::<Result<Vec<_>>>()?;
        let output_columns = self
            .output_columns
            .unwrap_or_else(|| inputs.first().map_or(0, |view| view.num_columns()));
        let output = DataChunkView::compose_rows(&inputs, &rows, output_columns)?;
        self.output_offset = end;
        Ok(Some(output))
    }
}
