mod paths;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::operators::source::ScanSource;
use crate::operators::source::scan::{ScanSourceConfig, ScanWorkerState, validate_file_scan};
use crate::pipeline::Source;
use crate::runtime::filter::RuntimeFilterSet;
use common::{Result, protocol::DataSource, statistics::QueryStatisticsContext};
use error::VeinError;
use storage::{
    CONNECTION_REVISION_OPTION, ReadStorage, StorageLocation,
};

use super::{DefaultExecutorBuilder, STORAGE_HANDLE_CACHE_CAPACITY};

impl DefaultExecutorBuilder {
    pub(super) fn build_source_inner(
        &self,
        source: &DataSource,
        runtime_filters: &RuntimeFilterSet,
        query_statistics: Option<Arc<QueryStatisticsContext>>,
        worker_state: Arc<ScanWorkerState>,
    ) -> Result<Box<dyn Source>> {
        match source {
            DataSource::Memory => Err(VeinError::internal("a DataSource::Memory task carries no payload to materialize")),
            DataSource::Intermediate(_) => Err(VeinError::internal("intermediate sources must be resolved by the query task executor")),
            DataSource::File(scan) => {
                validate_file_scan(scan)?;
                let (location, files) = paths::resolve(scan)?;
                let connection = scan.format_options
                    .iter()
                    .find(|option| option.key.eq_ignore_ascii_case("connection"))
                    .map(|option| option.value.as_str());
                let expected_revision_options = scan.format_options.iter()
                    .filter(|option| option.key.eq_ignore_ascii_case(CONNECTION_REVISION_OPTION))
                    .collect::<Vec<_>>();
                if expected_revision_options.len() > 1 {
                    return Err(VeinError::invalid_input("duplicate internal connection revision option"));
                }
                let expected_revision = expected_revision_options.first()
                    .map(|option| option.value.parse::<u64>()
                        .map_err(|_| VeinError::invalid_input("invalid internal connection revision")))
                    .transpose()?;
                let provider_options = scan.format_options
                    .iter()
                    .filter(|option| !option.key.eq_ignore_ascii_case("connection"))
                    .filter(|option| !option.key.eq_ignore_ascii_case(CONNECTION_REVISION_OPTION))
                    .map(|option| (option.key.clone(), option.value.clone()))
                    .collect::<Vec<_>>();
                let storage = self.storage_for(&location, connection, &provider_options, expected_revision)?;
                let provider = self.scan_providers.resolve(&scan.data_file_format)?;
                let source = ScanSource::new_with_worker_state(ScanSourceConfig {
                    storage,
                    files,
                    projected: scan.projected.clone(),
                    column_encoding_hints: scan.column_encoding_hints.clone(),
                    pushdown: scan.pushdown.clone(),
                    runtime_filters: runtime_filters.clone(),
                    metadata_store: self.metadata_store.clone(),
                    registry: self.registry.clone(),
                    expression_kernels: Arc::clone(&self.expression_kernels),
                    runtime_statistics: self.runtime_statistics.clone(),
                    statistics_scan: scan.runtime_statistics.clone(),
                }, provider, worker_state);
                let source = match query_statistics {
                    Some(context) => source.with_query_statistics_context(context),
                    None => source,
                };
                Ok(Box::new(source))
            }
            DataSource::Stream(_) => Err(VeinError::internal("this local executor supports only memory and file sources")),
        }
    }

    fn storage_for(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
        options: &[(String, String)],
        expected_revision: Option<u64>,
    ) -> Result<Arc<dyn ReadStorage>> {
        let factory = self.read_storage_factory.as_ref().ok_or_else(|| {
            VeinError::unsupported("file scans require a configured read-storage factory", None)
        })?;
        let connection_revision = factory.connection_revision(connection);
        if expected_revision.is_some() && connection_revision != expected_revision {
            return Err(VeinError::invalid_input(
                "storage connection changed after query planning; rebind the query",
            ));
        }
        let mut storages = self.storages.lock()
            .map_err(|_| VeinError::internal("read-storage cache mutex poisoned"))?;
        let key = super::StorageHandleKey {
            location: location.clone(),
            connection: connection.map(str::to_owned),
            options: options.to_vec(),
            connection_revision,
        };
        if connection_revision.is_some() {
            if let Some(storage) = storages.get(&key) {
                return Ok(Arc::clone(storage));
            }
        }
        if connection_revision.is_some() && storages.len() >= STORAGE_HANDLE_CACHE_CAPACITY {
            storages.clear();
        }
        let storage = factory.open_with_options(location, connection, options)?;
        let opened_revision = storage.connection_revision()
            .or_else(|| factory.connection_revision(connection));
        if connection_revision.is_some() && opened_revision != connection_revision {
            return Err(VeinError::invalid_input(
                "storage connection changed while opening a read handle; retry the query",
            ));
        }
        if expected_revision.is_some() && opened_revision != expected_revision {
            return Err(VeinError::invalid_input(
                "storage connection changed after query planning; rebind the query",
            ));
        }
        if connection_revision.is_some() {
            storages.insert(key, Arc::clone(&storage));
        }
        Ok(storage)
    }
}
