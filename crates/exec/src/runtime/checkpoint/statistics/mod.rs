//! Statistics collection over checkpoint views without gathering column payloads.
mod collector;

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use common::{Result, VeinError};

use super::relation::IntermediateRelation;
use collector::{collect_from_source, worker_count};

impl IntermediateRelation {
    /// Collect complete statistics without gathering the relation's column payloads.
    pub async fn collect_statistics(
        &self,
        schema: types::VeinSchemaRef,
    ) -> Result<Arc<catalog::TableStatistics>> {
        let mut source = self.source()?;
        let expected_rows = self.row_count()?;
        let statistics_schema = statistics_schema(self, &schema)?;
        let workers = worker_count(&source);
        let tracker = self.memory_tracker().clone();
        let span = tracing::Span::current();
        common::runtime::run_blocking(move || {
            let _entered = span.enter();
            let started = common::time::Instant::now();
            let (statistics, batches) = collect_from_source(
                &mut source, statistics_schema, expected_rows, &tracker, workers,
            )?;
            tracing::info!(target: "vein.adaptive", event = "adaptive_checkpoint_statistics",
                rows = expected_rows, batches, workers,
                columns = statistics.column_statistics.len(),
                ndv_columns = statistics.column_statistics.values().filter(|c| c.distinct_count.is_some()).count(),
                mcv_columns = statistics.column_statistics.values().filter(|c| c.most_common_values.is_some()).count(),
                histogram_columns = statistics.column_statistics.values().filter(|c| c.histogram.is_some()).count(),
                elapsed_us = started.elapsed().as_micros() as u64,
                payload_bytes_gathered = 0u64,
                collector_mode = if workers > 1 { "parallel_local_merge" } else { "single_worker" },
                "checkpoint synopsis computed from shared Arrow arrays");
            Ok(Arc::new(statistics))
        }).await
    }
}

fn statistics_schema(
    relation: &IntermediateRelation,
    schema: &types::VeinSchema,
) -> Result<SchemaRef> {
    if relation.schema_ref().as_ref() != &schema.to_arrow() {
        return Err(VeinError::internal(
            "checkpoint statistics schema does not match its relation",
        ));
    }
    let fields = relation.schema_ref().fields().iter().zip(&schema.fields)
        .map(|(field, column)| field.as_ref().clone()
            .with_name(common::statistics::intermediate_column_key(column.id)))
        .collect::<Vec<_>>();
    Ok(Arc::new(arrow::datatypes::Schema::new(fields)))
}
