//! Browser-only composition of Vein's existing engine and storage providers.

mod storage;
mod sample_storage;
pub(crate) use sample_storage::ManifestReadStorage;

use std::sync::Arc;

use common::statistics::RuntimeStatisticsStore;
use engine::local::{
    LocalEngineBuilder, LocalEngineComponents, LocalQueryEngine, StatisticsCheckpointPolicy,
};
use exec::operators::source::scan::ScanProviderRegistry;
use functions::FunctionRegistry;
use optimizer::OptimizerPipeline;
use parquet_connector::{
    catalog::{ParquetCatalog, ParquetExternalSourceResolver},
    scan::ParquetScanProvider,
};
use physical::DefaultPhysicalPlanner;
use ::storage::{ConnectionRegistry, ReadStorageFactory, StorageLocation};
use ::storage::opendal::{
    OpenDalReadStorageProviderFactory, OpenDalServiceProvider, OpenDalUriProvider, S3OpenDalProvider,
};
use error::{ErrorCategory, VeinResultExt};
use crate::{browser::files::BrowserFiles, file_storage::{FileIndex, FileStorage}};

use self::storage::{BrowserSpillFactory, ReadOnlyWriteStorage};

pub(crate) fn build_engine(
    registry: Arc<BrowserFiles>,
    files: FileIndex,
    manifest_storage: Option<ManifestReadStorage>,
) -> common::Result<LocalQueryEngine> {
    let (location, read_storage, external_read_storage, connection_registry):
        (StorageLocation, Arc<dyn ReadStorageFactory>, Arc<dyn ReadStorageFactory>, Arc<ConnectionRegistry>) = match manifest_storage {
        Some(manifest) => {
            let location = manifest.location().clone();
            let registry = Arc::new(ConnectionRegistry::new(manifest.provider_factory()));
            let named_factory: Arc<dyn ReadStorageFactory> = registry.clone();
            let overlay: Arc<dyn ReadStorageFactory> =
                Arc::new(manifest.with_fallback(named_factory));
            let external: Arc<dyn ReadStorageFactory> = registry.clone();
            (location, overlay, external, registry)
        }
        None => {
            let namespace = registry.namespace();
            let location = StorageLocation::uri(format!("browser-file://{namespace}"));
            let browser_provider: Arc<dyn OpenDalServiceProvider> = Arc::new(
                BrowserFileOpenDalProvider { namespace, files, registry },
            );
            let s3_provider: Arc<dyn OpenDalServiceProvider> =
                Arc::new(S3OpenDalProvider::new().with_anonymous_access());
            let uri_provider: Arc<dyn OpenDalServiceProvider> = Arc::new(OpenDalUriProvider::new());
            let unsupported_gcs: Arc<dyn OpenDalServiceProvider> = Arc::new(BrowserUnsupportedGcsProvider);
            let factory: Arc<dyn ReadStorageFactory> = Arc::new(
                OpenDalReadStorageProviderFactory::new(vec![
                    browser_provider, s3_provider, uri_provider, unsupported_gcs,
                ]),
            );
            let connections = Arc::new(ConnectionRegistry::new(factory));
            let read_storage: Arc<dyn ReadStorageFactory> = connections.clone();
            let external: Arc<dyn ReadStorageFactory> = connections.clone();
            (location, read_storage, external, connections)
        }
    };
    let runtime_statistics = RuntimeStatisticsStore::default();
    let parquet_catalog = Arc::new(
        ParquetCatalog::new(location, read_storage.as_ref())?
            .with_runtime_statistics_store(runtime_statistics.clone()),
    );
    let mut scan_providers = ScanProviderRegistry::empty();
    scan_providers.register(ParquetScanProvider::new())?;
    scan_providers.register(engine::local::FileListingScanProvider::default())?;

    let catalog: Arc<dyn plan::CatalogProvider> = parquet_catalog.clone();
    let statistics_provider: Arc<dyn common::statistics::analysis::StatisticsAnalysisProvider> =
        parquet_catalog;
    let external_sources = Arc::new(ParquetExternalSourceResolver::new(external_read_storage));
    let components = LocalEngineComponents {
        catalog,
        functions: Arc::new(FunctionRegistry::with_builtins()),
        scan_providers,
        read_storage_factory: read_storage,
        write_storage: Arc::new(ReadOnlyWriteStorage),
        statistics_provider,
        runtime_statistics,
        optimizer: Arc::new(OptimizerPipeline::production()),
        planner: Arc::new(DefaultPhysicalPlanner::new()),
        adaptive_policy: Arc::new(StatisticsCheckpointPolicy),
    };
    Ok(LocalEngineBuilder::new(components)
        .with_spill_storage_factory(Arc::new(BrowserSpillFactory))
        .with_external_source_resolver(external_sources)
        .with_connection_registry(connection_registry)
        .build())
}

/// Creates the manifest overlay using the same provider factory used by queries.
pub(crate) fn load_manifest_storage(
    location: StorageLocation,
    manifest: &str,
) -> common::Result<ManifestReadStorage> {
    let config: ManifestProviderConfig = serde_json::from_str(manifest)
        .map_err(|error| common::VeinError::invalid_input(format!("invalid storage manifest: {error}")))?;
    let mut providers: Vec<Arc<dyn OpenDalServiceProvider>> = Vec::new();
    if matches!(&location, StorageLocation::Uri(uri) if uri.starts_with("s3://")) {
        let mut provider = S3OpenDalProvider::new().with_anonymous_access();
        if let Some(region) = config.region {
            provider = provider.with_region(region);
        }
            providers.push(Arc::new(provider));
        }
        providers.push(Arc::new(OpenDalUriProvider::new()));
        providers.push(Arc::new(BrowserUnsupportedGcsProvider));
        if providers.is_empty() {
        return Err(common::VeinError::unsupported(
            format!("no browser OpenDAL provider is registered for {location:?}"),
            None,
        ));
    }
    let mut factory = OpenDalReadStorageProviderFactory::new(providers.clone());
    if let Some(name) = config.connection.as_deref() {
        if name.trim().is_empty() {
            return Err(common::VeinError::invalid_input("manifest connection name cannot be empty"));
        }
        factory = factory.with_connection(name, providers);
    }
    ManifestReadStorage::open(location, manifest, Arc::new(factory))
}

#[derive(serde::Deserialize)]
struct ManifestProviderConfig {
    #[serde(default)]
    region: Option<String>,
    #[serde(default)]
    connection: Option<String>,
}

/// OpenDAL service provider for files selected by the browser user.
struct BrowserFileOpenDalProvider {
    namespace: String,
    files: FileIndex,
    registry: Arc<BrowserFiles>,
}

impl OpenDalServiceProvider for BrowserFileOpenDalProvider {
    fn supports(&self, location: &StorageLocation) -> bool {
        matches!(location, StorageLocation::Uri(uri) if uri.strip_prefix("browser-file://") == Some(self.namespace.as_str()))
    }

    fn open(&self, location: &StorageLocation) -> common::Result<(StorageLocation, opendal::Operator)> {
        if !self.supports(location) {
            return Err(common::VeinError::unsupported(
                format!("browser file provider cannot open {location:?}"),
                None,
            ));
        }
        let operator = opendal::Operator::new(FileStorage::new(
            self.namespace.clone(),
            Arc::clone(&self.files),
            Arc::clone(&self.registry),
        ))
            .map_external_err(ErrorCategory::Storage, "open browser file storage")?;
        Ok((location.clone(), operator))
    }
}

struct BrowserUnsupportedGcsProvider;

impl OpenDalServiceProvider for BrowserUnsupportedGcsProvider {
    fn supports(&self, location: &StorageLocation) -> bool {
        matches!(location, StorageLocation::Uri(uri)
            if uri.starts_with("gs://") || uri.starts_with("gcs://"))
    }

    fn open(&self, _location: &StorageLocation) -> common::Result<(StorageLocation, opendal::Operator)> {
        Err(common::VeinError::unsupported(
            "GCS is unavailable in the browser WASM build; use the native CLI",
            None,
        ))
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        _options: &[(String, String)],
    ) -> common::Result<(StorageLocation, opendal::Operator)> {
        self.open(location)
    }
}
