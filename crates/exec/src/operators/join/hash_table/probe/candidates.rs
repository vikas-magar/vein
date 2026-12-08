use super::*;

impl<T, V> HashProbe<T, V>
where
    T: std::ops::Deref<Target=HashTable>,
    V: std::ops::Deref<Target=DataChunkView>,
{
    /// Performs one bounded quantum while retaining duplicate-chain position.
    pub(crate) fn step_batch(
        &mut self,
        output: &mut Vec<JoinMatch>,
        limit: usize,
        work_limit: usize,
        mut finished: impl FnMut() -> bool,
    ) -> Result<HashProbeStep> {
        let started = Instant::now();
        let phase_ns = self.metrics.hash_ns.saturating_add(self.metrics.bucket_ns);
        let result = self.scan_candidates_step(output, limit, work_limit, &mut finished);
        let preparation_ns = self.metrics.hash_ns.saturating_add(self.metrics.bucket_ns).saturating_sub(phase_ns);
        self.metrics.lookup_ns = self.metrics.lookup_ns.saturating_add(
            (started.elapsed().as_nanos() as u64).saturating_sub(preparation_ns));
        result
    }

    /// Compatibility drain for the legacy push adapter; resumable stages call `step_batch`.
    #[cfg(test)]
    pub(crate) fn next_batch(
        &mut self, output: &mut Vec<JoinMatch>, limit: usize, mut finished: impl FnMut() -> bool,
    ) -> Result<bool> {
        loop {
            match self.step_batch(output, limit, control::MAX_WORK_BETWEEN_POLLS, &mut finished)? {
                HashProbeStep::Matches => return Ok(true),
                HashProbeStep::Runnable => continue,
                HashProbeStep::Finished | HashProbeStep::Stopped => return Ok(false),
            }
        }
    }

    fn scan_candidates_step(
        &mut self, output: &mut Vec<JoinMatch>, limit: usize, work_limit: usize,
        finished: &mut impl FnMut() -> bool,
    ) -> Result<HashProbeStep> {
        output.clear();
        let mut remaining = work_limit.max(1);
        let mut budget = WorkBudget::for_batch(remaining);
        while remaining > 0 {
            if self.poll_control(&mut budget, finished)? { return Ok(HashProbeStep::Stopped); }
            if self.rows.is_empty() || (!self.existence && self.position == self.rows.len()) {
                if !self.load_window()? {
                    return Ok(if output.is_empty() { HashProbeStep::Finished } else { HashProbeStep::Matches });
                }
            }
            if self.existence && self.window_visited == self.rows.len() {
                if self.round_had_candidates {
                    self.round_had_candidates = false;
                    self.window_visited = 0;
                    self.position = 0;
                    if !output.is_empty() { return Ok(HashProbeStep::Matches); }
                    continue;
                }
                self.rows.clear();
                self.position = 0;
                self.window_visited = 0;
                continue;
            }

            let index = self.position;
            let row = self.window_start + index;
            if self.existence && self.accepted[row] {
                self.rows[index].head = NONE;
                self.advance_existence_row();
                remaining -= 1;
                continue;
            }
            let Some((hash, inline_key)) = self.rows[index].key else {
                self.advance_probe_row();
                remaining -= 1;
                continue;
            };
            let head = self.rows[index].head;
            if head == NONE {
                self.advance_probe_row();
                remaining -= 1;
                continue;
            }
            let entry_index = head as usize;
            let entry = self.table.entries[entry_index];
            self.rows[index].head = entry.next;
            self.examined = self.examined.saturating_add(1);
            let hash_matches = self.table.hashes[entry_index] == hash;
            if hash_matches { self.metrics.key_comparisons += 1; } else { self.metrics.hash_rejections += 1; }
            let same = hash_matches && if self.inline_i64 {
                self.table.keys_by_chunk[entry.chunk as usize].single_i64_value(
                    &self.table.chunks[entry.chunk as usize], entry.row as usize)? == inline_key
            } else {
                self.table.keys_by_chunk[entry.chunk as usize].equals(entry.row as usize,
                                                                      &self.table.chunks[entry.chunk as usize], &self.keys, row, &self.view)?
            };
            if hash_matches && !same { self.metrics.key_rejections += 1; }
            if same {
                self.round_had_candidates = true;
                output.push((row as u32, (entry.chunk, entry.row)));
                if self.existence { self.advance_existence_row(); }
                if output.len() >= limit { return Ok(HashProbeStep::Matches); }
            }
            remaining -= 1;
        }
        Ok(if output.is_empty() { HashProbeStep::Runnable } else { HashProbeStep::Matches })
    }

    fn advance_existence_row(&mut self) {
        self.position = (self.position + 1) % self.rows.len();
        self.window_visited += 1;
    }

    fn advance_probe_row(&mut self) {
        if self.existence { self.advance_existence_row(); } else { self.position += 1; }
    }
}
