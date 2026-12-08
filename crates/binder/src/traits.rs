use async_trait::async_trait;
use error::Result;
pub use functions::{FunctionCatalog as FunctionRegistry, FunctionKind, FunctionSignature, RuntimeKind};
use parser::ast::query::QueryNode;
use plan::{CatalogRevision, CatalogProvider, LogicalPlan};
use std::sync::Arc;

/// A logical plan together with the catalog revision used to bind it.
#[derive(Debug)]
pub struct BoundQuery {
    /// Bound logical plan.
    pub plan: LogicalPlan,
    /// Catalog revision pinned for all source resolution.
    pub catalog_revision: CatalogRevision,
}

/// Resolves explicit object URLs into metadata before a query is planned.
#[async_trait]
pub trait ExternalSourceResolver: Send + Sync {
    /// Inspects an external source and returns its schema and storage identities.
    async fn resolve(&self, url: &str, options: &[(String, String)]) -> Result<Arc<plan::TableMetadata>>;

    /// Inspects a path within an already identified storage namespace.
    async fn resolve_at(
        &self, _location: &storage::StorageLocation, _path: &storage::StorageObjectPath,
        _options: &[(String, String)],
    ) -> Result<Arc<plan::TableMetadata>> {
        Err(error::VeinError::unsupported("this format cannot inspect a root-relative source", None))
    }

    /// Resolves a path relative to a query-managed connection.
    async fn resolve_connection(
        &self, _name: &str, _path: &str, _options: &[(String, String)],
    ) -> Result<Arc<plan::TableMetadata>> {
        Err(error::VeinError::unsupported("relative storage sources require a connection registry", None))
    }

    /// Binds the metadata relation exposed by files() for a named connection.
    async fn resolve_files(&self, _name: &str, _path: &str) -> Result<Arc<plan::TableMetadata>> {
        Err(error::VeinError::unsupported("files() requires a connection registry", None))
    }

    /// Lists named provider connections available to query authors.
    fn connection_names(&self) -> Vec<String> { Vec::new() }
}

/// The core logical binder trait.
///
/// Binds an AST [`QueryNode`] into a validated, type-coerced [`LogicalPlan`].
/// The binder is a semantic frontend only: it resolves columns, types, scopes
/// and functions; plan optimization happens in a later pipeline stage.
#[async_trait]
pub trait LogicalBinder: Send + Sync {
    /// Binds a parsed statement into a validated, type-coerced LogicalPlan.
    /// `EXPLAIN` statements yield a [`LogicalPlan::Explain`] wrapper over the
    /// bound inner query.
    async fn bind<'a>(&self, node: &'a QueryNode<'a>) -> Result<LogicalPlan>;

    /// Binds a query and returns the catalog revision used for source resolution.
    async fn bind_with_catalog_revision<'a>(&self, node: &'a QueryNode<'a>) -> Result<BoundQuery> {
        Ok(BoundQuery {
            plan: self.bind(node).await?,
            catalog_revision: CatalogRevision::default(),
        })
    }

    /// Returns the underlying catalog, if available.
    fn catalog(&self) -> Option<&std::sync::Arc<dyn CatalogProvider>> {
        None
    }
}
