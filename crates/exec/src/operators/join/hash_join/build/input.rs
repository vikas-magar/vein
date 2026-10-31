use common::Result;
use common::time::Instant;
use error::VeinError;

use crate::pipeline::DataChunkView;
#[cfg(test)]
use crate::pipeline::PipelineNode;

use super::BuildSink;

#[async_trait::async_trait]
#[cfg(test)]
impl PipelineNode for BuildSink {
    async fn push(&mut self, view: DataChunkView) -> Result<()> {
        self.accumulate(view)
    }

    async fn flush(&mut self) -> Result<()> {
        self.complete()
    }
}

impl BuildSink {
    pub(crate) fn accumulate(&mut self, view: DataChunkView) -> Result<()> {
        self.rows += view.num_rows() as u64;
        let started = Instant::now();
        if let Some(writer) = self.spill_writer.as_mut() {
            writer.push(&view, &self.build_keys)?;
        } else {
            self.insert_in_memory(view)?;
        }
        self.insert_us += started.elapsed().as_micros() as u64;
        Ok(())
    }

    fn insert_in_memory(&mut self, view: DataChunkView) -> Result<()> {
        let table = self
            .table
            .as_mut()
            .ok_or_else(|| VeinError::internal("join build table is unavailable"))?;
        match table.insert(view.clone()) {
            Ok(()) => {
                if self.spill_schema.is_some() {
                    self.spill_backup.push(view);
                }
            }
            Err(VeinError::ResourceExhausted { .. }) if self.spill_schema.is_some() => {
                self.spill_after_memory_limit(view)?;
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn spill_after_memory_limit(&mut self, view: DataChunkView) -> Result<()> {
        let schema = self
            .spill_schema
            .as_ref()
            .ok_or_else(|| VeinError::internal("join spill schema is unavailable"))?
            .clone();
        let mut writer = super::super::super::spill::JoinSpillWriter::new(
            self.tracker.clone(),
            schema,
        )?;
        for retained in &self.spill_backup {
            writer.push(retained, &self.build_keys)?;
        }
        writer.push(&view, &self.build_keys)?;
        self.spill_writer = Some(writer);
        self.spill_backup.clear();
        self.table = None;
        tracing::info!(
            target: "vein.audit",
            event = "join_build_spill_started",
            rows = self.rows,
            "join build spill started"
        );
        Ok(())
    }

    pub(crate) fn complete(&mut self) -> Result<()> {
        if let Some(writer) = self.spill_writer.as_ref() {
            tracing::info!(
                target: "vein.audit",
                event = "join_build_spill_finished",
                rows = self.rows,
                spill_rows = writer.rows(),
                insert_us = self.insert_us,
                "join build spill finished"
            );
            return Ok(());
        }
        let table = self
            .table
            .as_ref()
            .ok_or_else(|| VeinError::internal("join build table is unavailable at flush"))?;
        let (keys, key_materialize_us) = table.build_key_materialization();
        tracing::info!(
            target: "vein.audit",
            event = "join_build_finished",
            rows = self.rows,
            table_rows = table.len(),
            build_chunks = table.chunk_count(),
            insert_us = self.insert_us,
            key_shared_columns = keys.shared_columns,
            key_gathered_columns = keys.gathered_columns,
            key_empty_columns = keys.empty_columns,
            key_gathered_output_buffer_bytes = keys.gathered_output_buffer_bytes,
            key_materialize_us,
            "join build finished"
        );
        Ok(())
    }
}
