use common::{Result, VeinError};
use std::cmp::Ordering;
use std::num::NonZeroUsize;

/// Bottom-up merge sort whose comparison/copy work can be resumed after a budget.
pub(super) struct MergeSortCursor<T> {
    values: Vec<T>,
    scratch: Vec<T>,
    width: usize,
    merge_start: usize,
    left: usize,
    middle: usize,
    right: usize,
    end: usize,
    active_merge: bool,
    finished: bool,
}

impl<T: Copy> MergeSortCursor<T> {
    pub(super) fn new(values: Vec<T>) -> Result<Self> {
        let finished = values.len() < 2;
        let mut scratch = Vec::new();
        scratch.try_reserve_exact(values.len()).map_err(|error| {
            VeinError::internal(format!("cannot reserve sort merge workspace: {error}"))
        })?;
        Ok(Self {
            values,
            scratch,
            width: 1,
            merge_start: 0,
            left: 0,
            middle: 0,
            right: 0,
            end: 0,
            active_merge: false,
            finished,
        })
    }

    pub(super) fn advance(
        &mut self,
        budget: NonZeroUsize,
        compare: &mut impl FnMut(&T, &T) -> Result<Ordering>,
    ) -> Result<bool> {
        let mut work = 0;
        while !self.finished && work < budget.get() {
            if !self.active_merge {
                if self.merge_start >= self.values.len() {
                    std::mem::swap(&mut self.values, &mut self.scratch);
                    self.scratch.clear();
                    self.width = self.width.saturating_mul(2);
                    self.merge_start = 0;
                    if self.width >= self.values.len() {
                        self.finished = true;
                        break;
                    }
                }
                self.start_merge();
            }
            self.copy_one(compare)?;
            work += 1;
        }
        Ok(self.finished)
    }

    fn start_merge(&mut self) {
        self.left = self.merge_start;
        self.middle = self.left.saturating_add(self.width).min(self.values.len());
        self.right = self.middle;
        self.end = self
            .merge_start
            .saturating_add(self.width.saturating_mul(2))
            .min(self.values.len());
        self.active_merge = true;
    }

    fn copy_one(&mut self, compare: &mut impl FnMut(&T, &T) -> Result<Ordering>) -> Result<()> {
        let next = match (self.left < self.middle, self.right < self.end) {
            (true, true)
            if compare(&self.values[self.left], &self.values[self.right])?
                != Ordering::Greater =>
                {
                    let value = self.values[self.left];
                    self.left += 1;
                    value
                }
            (true, true) => {
                let value = self.values[self.right];
                self.right += 1;
                value
            }
            (true, false) => {
                let value = self.values[self.left];
                self.left += 1;
                value
            }
            (false, true) => {
                let value = self.values[self.right];
                self.right += 1;
                value
            }
            (false, false) => {
                self.merge_start = self.end;
                self.active_merge = false;
                return Ok(());
            }
        };
        self.scratch.push(next);
        if self.scratch.len() == self.end {
            self.merge_start = self.end;
            self.active_merge = false;
        }
        Ok(())
    }

    pub(super) fn into_values(self) -> Vec<T> {
        debug_assert!(self.finished);
        self.values
    }
}
