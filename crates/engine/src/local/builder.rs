use std::sync::Arc;

use binder::QueryBinder;
use binder::ExternalSourceResolver;
use exec::factory::TaskExecutorBuilder;
use exec::runtime::TaskExecutor;
use exec::spill::SpillStorageFactory;
use functions::FunctionCatalog;

use super::{LocalEngineComponents, LocalQueryEngine};

/// Builds a local query engine from explicitly selected services.
pub struct LocalEngineBuilder {
    components: LocalEngineComponents,
    spill_storage_factory: Option<Arc<dyn SpillStorageFactory>>,
    external_source_resolver: Option<Arc<dyn ExternalSourceResolver>>,
    connection_registry: Option<Arc<storage::ConnectionRegistry>>,
}

impl LocalEngineBuilder {
    /// Creates a builder that requires explicit catalog, storage, optimizer,
    /// planner, functions, and scan-provider implementations.
    pub fn new(components: LocalEngineComponents) -> Self {
        Self { components, spill_storage_factory: None, external_source_resolver: None, connection_registry: None }
    }

    /// Installs query-scoped spill storage without replacing the engine's other providers.
    pub fn with_spill_storage_factory(mut self, factory: Arc<dyn SpillStorageFactory>) -> Self {
        self.spill_storage_factory = Some(factory);
        self
    }

    /// Installs a format adapter for explicit external object URLs.
    pub fn with_external_source_resolver(mut self, resolver: Arc<dyn ExternalSourceResolver>) -> Self {
        self.external_source_resolver = Some(resolver);
        self
    }

    /// Installs the session registry used for SQL-managed connections and relative sources.
    pub fn with_connection_registry(mut self, registry: Arc<storage::ConnectionRegistry>) -> Self {
        self.connection_registry = Some(registry);
        self
    }

    /// Constructs orchestration and a task executor using the same metadata
    /// cache exposed by the injected catalog.
    pub fn build(self) -> LocalQueryEngine {
        let Self { components, spill_storage_factory, external_source_resolver, connection_registry } = self;
        let LocalEngineComponents {
            catalog,
            functions,
            scan_providers,
            read_storage_factory,
            write_storage,
            statistics_provider,
            runtime_statistics,
            optimizer,
            planner,
            adaptive_policy,
        } = components;
        let optimizer = Arc::new(
            optimizer.as_ref().clone()
                .with_aggregate_decomposition_provider(functions.clone()),
        );
        let metadata_store = catalog.metadata_store();
        let function_catalog: Arc<dyn FunctionCatalog> = functions.clone();
        let mut task_executor = TaskExecutorBuilder::new()
            .with_read_storage_factory(read_storage_factory)
            .with_metadata_store(metadata_store)
            .with_runtime_statistics_store(runtime_statistics.clone())
            .with_scan_provider_registry(scan_providers)
            .with_function_registry(functions)
            .with_write_storage(write_storage.clone());
        if let Some(factory) = spill_storage_factory {
            task_executor = task_executor.with_spill_storage_factory(factory);
        }
        let executor: Arc<dyn TaskExecutor> = Arc::new(task_executor.build());
        let mut binder = QueryBinder::new(catalog, function_catalog);
        let connection_sources = connection_registry.map(|registry| {
            Arc::new(super::connection::ConnectionSources::new(registry, external_source_resolver.clone()))
        });
        let resolver = if let Some(sources) = &connection_sources {
            Some(Arc::clone(sources) as Arc<dyn ExternalSourceResolver>)
        } else {
            external_source_resolver
        };
        if let Some(resolver) = resolver {
            binder = binder.with_external_source_resolver(resolver);
        }
        LocalQueryEngine {
            binder,
            optimizer,
            planner,
            adaptive_policy,
            executor,
            write_storage,
            statistics_provider,
            runtime_statistics,
            connection_sources,
        }
    }
}
