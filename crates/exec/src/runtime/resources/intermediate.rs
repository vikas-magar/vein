use common::cancellation::CancellationRegistration;
use common::identifiers::IntermediateSourceId;
use common::Result;

use crate::runtime::checkpoint::{IntermediateRelation, IntermediateRelationSource};

use super::QueryExecutionResources;

impl QueryExecutionResources {
    /// Registers one checkpoint under this query identity until cancellation or owner drop.
    pub fn register_intermediate_source(
        &self,
        source_id: IntermediateSourceId,
        relation: IntermediateRelation,
    ) -> Result<CancellationRegistration> {
        let registration = self.intermediate_sources.register(
            self.query_id,
            source_id,
            relation,
        )?;
        self.cancel.on_cancel(move || drop(registration))
    }

    /// Opens a fresh replay cursor from this query's checkpoint registry.
    pub fn intermediate_source(
        &self,
        source_id: IntermediateSourceId,
    ) -> Result<IntermediateRelationSource> {
        self.intermediate_sources.source(self.query_id, source_id)
    }
}
