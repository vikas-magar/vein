use common::Result;
use std::cmp::Ordering;

/// Retains the smallest `capacity` values using a max-heap of row references.
pub(super) struct BoundedTopN<T> {
    pub(super) capacity: usize,
    pub(super) entries: Vec<T>,
}

pub(super) enum TopNChange<T> {
    Rejected,
    Inserted,
    Replaced(T),
}

impl<T> BoundedTopN<T> {
    pub(super) fn new(capacity: usize) -> Self {
        Self { capacity, entries: Vec::new() }
    }

    pub(super) fn is_full(&self) -> bool {
        self.entries.len() >= self.capacity
    }

    #[cfg(test)]
    pub(super) fn peek(&self) -> Option<&T> {
        self.entries.first()
    }

    pub(super) fn offer(
        &mut self,
        value: T,
        compare: &mut impl FnMut(&T, &T) -> Result<Ordering>,
    ) -> Result<TopNChange<T>> {
        if self.capacity == 0 {
            return Ok(TopNChange::Rejected);
        }
        if self.entries.len() < self.capacity {
            self.entries.push(value);
            self.sift_up(self.entries.len() - 1, compare)?;
            return Ok(TopNChange::Inserted);
        }
        if compare(&value, &self.entries[0])? != Ordering::Less {
            return Ok(TopNChange::Rejected);
        }
        let worst = std::mem::replace(&mut self.entries[0], value);
        self.sift_down(0, compare)?;
        Ok(TopNChange::Replaced(worst))
    }

    fn sift_up(
        &mut self,
        mut child: usize,
        compare: &mut impl FnMut(&T, &T) -> Result<Ordering>,
    ) -> Result<()> {
        while child > 0 {
            let parent = (child - 1) / 2;
            if compare(&self.entries[parent], &self.entries[child])? != Ordering::Less { break; }
            self.entries.swap(parent, child);
            child = parent;
        }
        Ok(())
    }

    fn sift_down(
        &mut self,
        mut parent: usize,
        compare: &mut impl FnMut(&T, &T) -> Result<Ordering>,
    ) -> Result<()> {
        loop {
            let left = parent * 2 + 1;
            if left >= self.entries.len() { return Ok(()); }
            let right = left + 1;
            let worst = if right < self.entries.len()
                && compare(&self.entries[left], &self.entries[right])? == Ordering::Less
            { right } else { left };
            if compare(&self.entries[parent], &self.entries[worst])? != Ordering::Less {
                return Ok(());
            }
            self.entries.swap(parent, worst);
            parent = worst;
        }
    }
}
