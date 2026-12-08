use std::path::PathBuf;
use std::sync::Arc;
use std::collections::BTreeMap;

use common::Result;
use common::statistics::RuntimeStatisticsStore;
use engine::local::{FileListingScanProvider, LocalEngineBuilder, LocalEngineComponents, StatisticsCheckpointPolicy};
use exec::operators::sink::WriteStorage;
use exec::operators::source::scan::ScanProviderRegistry;
use functions::FunctionRegistry;
use parquet_connector::catalog::{ParquetCatalog, ParquetExternalSourceResolver, ParquetStatisticsPublisher};
use parquet_connector::scan::ParquetScanProvider;
use parquet_connector::writer::ParquetWriteStorage;
use plan::CatalogProvider;
use storage::opendal::{
    FilesystemOpenDalProvider, OpenDalReadStorageProviderFactory, OpenDalServiceProvider,
    OpenDalUriProvider, S3OpenDalProvider,
};
use storage::{ConnectionRegistry, ReadStorageFactory, StorageLocation};

pub use engine::local::{
    AdaptiveBoundary, AdaptiveCheckpointPolicy, LocalQuery, LocalQueryEngine, LocalResultStream,
};

#[cfg(test)]
mod tests;

/// Creates the configured test engine from the connector composition used by CLI.
#[cfg(test)]
pub(crate) fn test_engine(data_root: impl Into<PathBuf>) -> LocalQueryEngine {
    build_local_engine(data_root).expect("construct local test engine")
}

/// Composes the generic local engine with filesystem and Parquet providers.
pub fn build_local_engine(data_root: impl Into<PathBuf>) -> Result<LocalQueryEngine> {
    build_local_engine_with_connections(data_root, configured_s3_connections()?)
}

/// Composes the native engine with caller-supplied, named OpenDAL connections.
///
/// Query text may select one with `WITH (connection = 'name')`; credentials
/// remain in the provider's credential chain or host configuration.
pub fn build_local_engine_with_connections(
    data_root: impl Into<PathBuf>,
    connections: impl IntoIterator<Item = (String, Vec<Arc<dyn OpenDalServiceProvider>>)>,
) -> Result<LocalQueryEngine> {
    let data_root = data_root.into();
    let runtime_statistics = RuntimeStatisticsStore::default();
    let factory = connections.into_iter().fold(
        OpenDalReadStorageProviderFactory::new(vec![
            Arc::new(FilesystemOpenDalProvider),
            Arc::new(OpenDalUriProvider::new()),
            Arc::new(S3OpenDalProvider::new()),
        ]),
        |factory, (name, providers)| factory.with_connection(name, providers),
    );
    let connections = Arc::new(ConnectionRegistry::new(Arc::new(factory)));
    let read_storage_factory: Arc<dyn ReadStorageFactory> = connections.clone();
    let parquet_writer = Arc::new(ParquetWriteStorage::new(data_root.clone()));
    let write_storage: Arc<dyn WriteStorage> = parquet_writer.clone();
    let statistics_publisher: Arc<dyn ParquetStatisticsPublisher> = parquet_writer;
    let parquet_catalog = ParquetCatalog::new(
        StorageLocation::local(data_root),
        read_storage_factory.as_ref(),
    )?
    .with_runtime_statistics_store(runtime_statistics.clone())
    .with_statistics_publisher(statistics_publisher);
    let statistics_provider = Arc::new(parquet_catalog.clone());
    let catalog: Arc<dyn CatalogProvider> = Arc::new(parquet_catalog);
    let functions = Arc::new(FunctionRegistry::with_builtins());
    let external_sources = Arc::new(ParquetExternalSourceResolver::new(Arc::clone(&read_storage_factory)));
    let mut scan_providers = ScanProviderRegistry::empty();
    scan_providers.register(ParquetScanProvider::default())?;
    scan_providers.register(FileListingScanProvider::default())?;

    let components = LocalEngineComponents {
        catalog,
        functions,
        scan_providers,
        read_storage_factory,
        write_storage,
        statistics_provider,
        runtime_statistics,
        optimizer: Arc::new(optimizer::OptimizerPipeline::default()),
        planner: Arc::new(physical::DefaultPhysicalPlanner::new()),
        adaptive_policy: Arc::new(StatisticsCheckpointPolicy),
    };
    Ok(LocalEngineBuilder::new(components)
        .with_connection_registry(connections)
        .with_external_source_resolver(external_sources)
        .build())
}

#[derive(serde::Deserialize)]
struct S3ConnectionSettings {
    region: Option<String>,
    endpoint: Option<String>,
    #[serde(default)]
    anonymous: bool,
}

fn configured_s3_connections(
) -> Result<Vec<(String, Vec<Arc<dyn OpenDalServiceProvider>>)>> {
    let Ok(configuration) = std::env::var("VEIN_S3_CONNECTIONS") else {
        return Ok(Vec::new());
    };
    let settings: BTreeMap<String, S3ConnectionSettings> =
        serde_json::from_str(&configuration).map_err(|error| {
            common::VeinError::invalid_input(format!(
                "VEIN_S3_CONNECTIONS must be a JSON object: {error}"
            ))
        })?;
    settings
        .into_iter()
        .map(|(name, settings)| {
            if name.trim().is_empty() {
                return Err(common::VeinError::invalid_input(
                    "S3 connection names cannot be empty",
                ));
            }
            let mut provider = S3OpenDalProvider::new();
            if let Some(region) = settings.region {
                provider = provider.with_region(region);
            }
            if let Some(endpoint) = settings.endpoint {
                provider = provider.with_endpoint(endpoint);
            }
            if settings.anonymous {
                provider = provider.with_anonymous_access();
            }
            Ok((name, vec![Arc::new(provider) as Arc<dyn OpenDalServiceProvider>]))
        })
        .collect()
}
