use std::sync::Arc;

use crate::operators::join::hash_join::BuildResult;
use crate::operators::join::hash_table::HashTable;
use common::{Result, VeinError};

use super::JoinPipelineState;

impl JoinPipelineState {
    fn has_published_table(&self) -> Result<bool> {
        Ok(self.in_memory_table.lock()
            .map_err(|_| VeinError::internal("join table publication lock poisoned"))?
            .is_some())
    }

    fn publish_table(&self, table: Arc<HashTable>) -> Result<()> {
        let mut published = self.in_memory_table.lock()
            .map_err(|_| VeinError::internal("join table publication lock poisoned"))?;
        if published.is_some() {
            return Err(VeinError::internal("join build table was published more than once"));
        }
        *published = Some(table);
        Ok(())
    }

    pub(super) fn combine_parallel_build(&self, result: BuildResult) -> Result<()> {
        let BuildResult::InMemory(table) = result else {
            return Err(VeinError::internal("parallel join build unexpectedly spilled"));
        };
        let table = Arc::try_unwrap(table)
            .map_err(|_| VeinError::internal("parallel join build table is still shared"))?;
        let mut combined = self.parallel_build.lock()
            .map_err(|_| VeinError::internal("parallel join build state lock poisoned"))?;
        match combined.as_mut() {
            Some(current) => current.merge(table),
            None => {
                *combined = Some(table);
                Ok(())
            }
        }
    }

    /// Called when the dependent probe pipeline becomes runnable, after every build worker combined.
    pub(super) fn publish_parallel_build(&self) -> Result<()> {
        if self.has_published_table()? {
            return Ok(());
        }
        let mut combined = self.parallel_build.lock()
            .map_err(|_| VeinError::internal("parallel join build state lock poisoned"))?;
        if self.has_published_table()? {
            return Ok(());
        }
        let table = combined.take()
            .ok_or_else(|| VeinError::internal("parallel join build completed without a table"))?;
        let table = Arc::new(table);
        if let Some(filters) = &self.runtime_filters {
            filters.publish(&table, &self.tracker)?;
        }
        self.publish_table(table)
    }

    pub(super) fn publish_build_result(&self, result: BuildResult) -> Result<()> {
        match result {
            BuildResult::InMemory(table) => {
                if let Some(filters) = &self.runtime_filters {
                    filters.publish(&table, &self.tracker)?;
                }
                self.publish_table(table)
            }
            spilled @ BuildResult::Spilled { .. } => {
                let mut published = self.build_result.lock()
                    .map_err(|_| VeinError::internal("join build publication lock poisoned"))?;
                if published.is_some() {
                    return Err(VeinError::internal("join build result was published more than once"));
                }
                *published = Some(spilled);
                Ok(())
            }
        }
    }
}
