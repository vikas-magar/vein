use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use common::identifiers::{IntermediateSourceId, QueryId};
use common::Result;
use error::VeinError;

use super::relation::{IntermediateRelation, IntermediateRelationSource};

/// Query-local lookup for sealed relations referenced by physical fragments.
#[derive(Clone, Default)]
pub struct IntermediateSourceRegistry {
    entries: Arc<Mutex<HashMap<(QueryId, IntermediateSourceId), IntermediateRelation>>>,
}

/// RAII registration keeping a checkpoint relation available to a continuation.
pub struct IntermediateSourceRegistration {
    key: (QueryId, IntermediateSourceId),
    entries: Weak<Mutex<HashMap<(QueryId, IntermediateSourceId), IntermediateRelation>>>,
}

impl IntermediateSourceRegistry {
    /// Registers one relation under its owning query and stable source identity.
    pub fn register(
        &self,
        query_id: QueryId,
        source_id: IntermediateSourceId,
        relation: IntermediateRelation,
    ) -> Result<IntermediateSourceRegistration> {
        let key = (query_id, source_id);
        let mut entries = self.entries.lock()
            .map_err(|_| VeinError::internal("intermediate source registry poisoned"))?;
        if entries.contains_key(&key) {
            return Err(VeinError::internal(
                "intermediate source identifier already registered",
            ));
        }
        entries.insert(key, relation);
        Ok(IntermediateSourceRegistration {
            key,
            entries: Arc::downgrade(&self.entries),
        })
    }

    /// Opens a fresh replay cursor for a registered relation.
    pub fn source(
        &self,
        query_id: QueryId,
        source_id: IntermediateSourceId,
    ) -> Result<IntermediateRelationSource> {
        let relation = self.entries.lock()
            .map_err(|_| VeinError::internal("intermediate source registry poisoned"))?
            .get(&(query_id, source_id))
            .cloned()
            .ok_or_else(|| VeinError::internal(
                "intermediate source is not registered for this query",
            ))?;
        relation.source()
    }
}

impl Drop for IntermediateSourceRegistration {
    fn drop(&mut self) {
        if let Some(entries) = self.entries.upgrade()
            && let Ok(mut entries) = entries.lock() {
            entries.remove(&self.key);
        }
    }
}
