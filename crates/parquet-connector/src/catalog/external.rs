use std::sync::Arc;
use async_trait::async_trait;
use binder::ExternalSourceResolver;
use catalog::{MetadataStore, TableType};
use error::{Result, VeinError};
use plan::TableMetadata;
use storage::{
    CONNECTION_REVISION_OPTION, CONNECTION_REVISION_PROPERTY, ReadStorageFactory,
    StorageLocation, StorageObjectPath,
};
use super::discovery::list_visible_parquet_files;
use super::metadata::inspect_files;
mod uri;
use uri::split_object_url;

/// Resolves one explicit Parquet URL through configured providers.
pub struct ParquetExternalSourceResolver { factory: Arc<dyn ReadStorageFactory> }

impl ParquetExternalSourceResolver {
    /// Creates a resolver backed by the shared read factory.
    pub fn new(factory: Arc<dyn ReadStorageFactory>) -> Self { Self { factory } }

    /// Lists configured provider connection names for SQL-console discovery.
    pub fn connection_names(&self) -> Vec<String> { self.factory.connection_names() }

    async fn inspect(
        &self, location: &StorageLocation, path: &StorageObjectPath,
        options: &[(String, String)], is_prefix: bool,
    ) -> Result<Arc<TableMetadata>> {
        validate_options(options)?;
        let connection = option(options, "connection");
        let provider_options = options.iter()
            .filter(|(key, _)| !key.eq_ignore_ascii_case("format") && !key.eq_ignore_ascii_case("connection"))
            .cloned()
            .collect::<Vec<_>>();
        let storage = self.factory.open_with_options(location, connection, &provider_options)?;
        let paths = if is_prefix {
            let prefix = path.as_str().trim_end_matches('/');
            let list_prefix = if prefix.is_empty() {
                StorageObjectPath::new("")
            } else {
                StorageObjectPath::new(format!("{prefix}/"))
            };
            let paths = list_visible_parquet_files(storage.as_ref(), &list_prefix).await?;
            if paths.is_empty() {
                return Err(VeinError::not_found(format!(
                    "no Parquet files found under prefix '{prefix}' at {location:?}"
                )));
            }
            paths
        } else {
            vec![path.clone()]
        };
        let name = path.as_str().trim_end_matches('/').rsplit('/').next().unwrap_or_default();
        let mut metadata = inspect_files(
            name, location, path, &paths, &storage, &MetadataStore::new(),
        ).await?.with_table_type(TableType::External);
        if let Some(revision) = storage.connection_revision() {
            metadata.properties.insert(
                CONNECTION_REVISION_PROPERTY.into(),
                revision.to_string(),
            );
        }
        Ok(Arc::new(metadata))
    }
}

#[async_trait]
impl ExternalSourceResolver for ParquetExternalSourceResolver {
    async fn resolve(&self, url: &str, options: &[(String, String)]) -> Result<Arc<TableMetadata>> {
        let (location, path, is_prefix) = split_object_url(url)?;
        self.inspect(&location, &path, options, is_prefix).await
    }

    async fn resolve_at(
        &self, location: &StorageLocation, path: &StorageObjectPath, options: &[(String, String)],
    ) -> Result<Arc<TableMetadata>> {
        let value = path.as_str();
        let is_prefix = value.ends_with('/') || !value.to_ascii_lowercase().ends_with(".parquet");
        self.inspect(location, path, options, is_prefix).await
    }

    fn connection_names(&self) -> Vec<String> { self.connection_names() }
}

fn option<'a>(options: &'a [(String, String)], name: &str) -> Option<&'a str> {
    options
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn validate_options(options: &[(String, String)]) -> Result<()> {
    let mut seen_format = false;
    let mut seen_connection = false;
    for (key, value) in options {
        if key.eq_ignore_ascii_case("format") {
            if std::mem::replace(&mut seen_format, true) {
                return Err(VeinError::invalid_input("format option was specified more than once"));
            }
            if !value.eq_ignore_ascii_case("parquet") {
                return Err(VeinError::unsupported("only Parquet external sources are supported", None));
            }
        } else if key.eq_ignore_ascii_case("connection") {
            if std::mem::replace(&mut seen_connection, true) {
                return Err(VeinError::invalid_input("connection option was specified more than once"));
            }
            if value.trim().is_empty() {
                return Err(VeinError::invalid_input("connection name cannot be empty"));
            }
        } else if key.eq_ignore_ascii_case(CONNECTION_REVISION_OPTION) {
            return Err(VeinError::invalid_input("connection revision is a reserved internal scan option"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
