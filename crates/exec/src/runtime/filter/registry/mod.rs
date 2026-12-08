//! Query-plan-local publication of filters for their exact source node.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use common::protocol::extension::OperatorNodeId;
use common::{Result, VeinError};

use super::RuntimeFilterSet;

/// Publishes immutable filters after their build barrier and before source readiness.
#[derive(Default)]
pub(crate) struct RuntimeFilterRegistry {
    filters: Mutex<HashMap<OperatorNodeId, Arc<RuntimeFilterSet>>>,
}

impl RuntimeFilterRegistry {
    /// Publishes one filter set for a canonical scan node.
    ///
    /// Re-publishing the same handle is idempotent; a different set indicates
    /// that one canonical source was assigned conflicting build decisions.
    pub(crate) fn publish(
        &self,
        scan: OperatorNodeId,
        filters: Arc<RuntimeFilterSet>,
    ) -> Result<()> {
        if filters.is_empty() {
            return Ok(());
        }
        let mut published = self.filters.lock()
            .map_err(|_| VeinError::internal("runtime filter registry poisoned"))?;
        if let Some(existing) = published.get(&scan) {
            if Arc::ptr_eq(existing, &filters) {
                return Ok(());
            }
            return Err(VeinError::internal(
                "runtime filters already published for this canonical scan",
            ));
        }
        published.insert(scan, filters);
        Ok(())
    }

    /// Returns the source's immutable filter set without cloning filter payloads.
    pub(crate) fn filters_for(
        &self,
        scan: OperatorNodeId,
    ) -> Result<Option<Arc<RuntimeFilterSet>>> {
        let published = self.filters.lock()
            .map_err(|_| VeinError::internal("runtime filter registry poisoned"))?;
        Ok(published.get(&scan).cloned())
    }
}

#[cfg(test)]
mod tests;
