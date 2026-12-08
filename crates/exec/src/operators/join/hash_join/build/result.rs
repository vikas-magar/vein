use std::sync::Arc;

use common::Result;
use error::VeinError;

use crate::operators::join::hash_table::HashTable;
use crate::operators::join::spill::{JoinSpillRun, JoinSpillSchema};

use super::BuildSink;

pub(crate) enum BuildResult {
    InMemory(Arc<HashTable>),
    Spilled {
        run: JoinSpillRun,
        schema: JoinSpillSchema,
        has_null_keys: bool,
    },
}

impl BuildSink {
    pub(crate) fn finish_with_spill(mut self) -> Result<BuildResult> {
        if let Some(table) = self.table.take() {
            return Ok(BuildResult::InMemory(Arc::new(table)));
        }
        let writer = self
            .spill_writer
            .take()
            .ok_or_else(|| VeinError::internal("spilled join build has no writer"))?;
        let has_null_keys = writer.has_null_keys();
        let run = writer.finish()?;
        tracing::info!(
            target: "vein.audit",
            event = "join_build_spill_committed",
            rows = run.rows,
            bytes = run.bytes,
            "join build spill committed"
        );
        Ok(BuildResult::Spilled {
            run,
            schema: self
                .spill_schema
                .take()
                .ok_or_else(|| VeinError::internal("spilled join build has no schema"))?,
            has_null_keys,
        })
    }
}
