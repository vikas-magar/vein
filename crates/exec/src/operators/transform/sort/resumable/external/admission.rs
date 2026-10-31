use super::*;
use crate::operators::transform::sort::SPILL_MERGE_FAN_IN;
use std::num::NonZeroUsize;

impl ExternalSortCursor {
    pub(super) fn admit_group(&self) -> Result<(SortSpillMergeCursor, usize, bool)> {
        let mut count = self.remaining.len().min(self.merge_fan_in).min(SPILL_MERGE_FAN_IN);
        let mut rows = self.config.output_batch_rows().get().min(self.config.work_quantum().get());
        loop {
            let final_merge = count == self.remaining.len() && self.next_pass.is_empty();
            let columns = if final_merge { self.output_columns } else { self.schema.fields().len() };
            let runs = self.remaining.iter().take(count).cloned().collect::<Vec<_>>();
            // Keep decode/output headroom while admitting the merge workspace.
            let available = self.tracker.limit().saturating_sub(self.tracker.used());
            let headroom = self.tracker.reserve(available / 2, "sort merge decode headroom")?;
            let config = SortExecutionConfig::new(self.config.work_quantum(),
                NonZeroUsize::new(rows).expect("merge output bound is nonzero"));
            let result = SortSpillMergeCursor::new(&runs, &self.plan, columns, &self.tracker, config);
            drop(headroom);
            match result {
                Ok(cursor) => return Ok((cursor, count, final_merge)),
                Err(VeinError::ResourceExhausted { resource, .. })
                    if resource == "sort merge workspace" && (rows > 1 || count > 2) =>
                {
                    if rows > 1 { rows = rows.div_ceil(2); }
                    else { count = count.div_ceil(2); }
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(super) fn retry_group(&mut self, error: VeinError) -> Result<()> {
        let retryable = self.cursor.as_ref().is_some_and(|cursor| cursor.is_initializing())
            && matches!(&error, VeinError::ResourceExhausted { resource, .. }
                if resource == "sort spill arrays" || resource == "sort merge frontier");
        if !retryable || self.active_group_count <= 2 {
            return Err(error);
        }
        self.merge_fan_in = self.active_group_count.div_ceil(2);
        self.cursor = None;
        self.encoder = None;
        self.final_merge = false;
        self.active_group_count = 0;
        Ok(())
    }
}
