use std::sync::Arc;

use async_trait::async_trait;
use binder::ExternalSourceResolver;
use common::{Result, VeinError};
use plan::{TableMetadata, VeinSchema};
use storage::{
    ConnectionRegistry, ReadStorageFactory, StorageFileMetadata, StorageLocation,
    CONNECTION_REVISION_PROPERTY,
    StorageObjectIdentity, StorageObjectVersion,
};

use super::file_listing;

mod statements;

pub(super) struct ConnectionSources {
    registry: Arc<ConnectionRegistry>,
    external: Option<Arc<dyn ExternalSourceResolver>>,
}

impl ConnectionSources {
    pub(super) fn new(
        registry: Arc<ConnectionRegistry>,
        external: Option<Arc<dyn ExternalSourceResolver>>,
    ) -> Self {
        Self { registry, external }
    }

    pub(super) fn set_secret(&self, name: &str, value: &str) -> Result<()> {
        self.registry.set_secret(name, value)
    }

    pub(super) fn remove_secret(&self, name: &str) -> Result<()> {
        self.registry.remove_secret(name)
    }

    pub(super) fn secret_names(&self) -> Result<Vec<String>> {
        self.registry.secret_names()
    }

    fn external(&self) -> Result<&dyn ExternalSourceResolver> {
        self.external.as_deref().ok_or_else(|| {
            VeinError::unsupported("no external file format resolver is configured", None)
        })
    }
}

#[async_trait]
impl ExternalSourceResolver for ConnectionSources {
    async fn resolve(&self, url: &str, options: &[(String, String)]) -> Result<Arc<TableMetadata>> {
        self.external()?.resolve(url, options).await
    }

    async fn resolve_connection(
        &self, name: &str, path: &str, options: &[(String, String)],
    ) -> Result<Arc<TableMetadata>> {
        let (root, path, revision) = self.registry.resolve_with_revision(name, path)?;
        let metadata = self.external()?.resolve_at(&root, &path, options).await?;
        let resolved_revision = metadata.properties.get(CONNECTION_REVISION_PROPERTY)
            .and_then(|value| value.parse::<u64>().ok());
        if resolved_revision != Some(revision) {
            return Err(VeinError::invalid_input(
                "storage connection changed while resolving source; rebind the query",
            ));
        }
        Ok(metadata)
    }

    async fn resolve_files(&self, name: &str, path: &str) -> Result<Arc<TableMetadata>> {
        let (root, path, revision) = self.registry.resolve_with_revision(name, path)?;
        let source = storage_path(&root, path.as_str());
        let metadata = StorageFileMetadata {
            identity: StorageObjectIdentity::new(root, path),
            size_bytes: 0,
            version: StorageObjectVersion::default(),
        };
        let schema = Arc::new(VeinSchema::try_from(&file_listing::schema())?);
        let mut table = TableMetadata::new("files", schema)
            .with_location(source.clone())
            .with_file_format(file_listing::FORMAT)
            .with_files(vec![source])
            .with_storage_metadata(vec![metadata]);
        table.properties.insert(CONNECTION_REVISION_PROPERTY.into(), revision.to_string());
        Ok(Arc::new(table))
    }

    fn connection_names(&self) -> Vec<String> {
        self.registry.connection_names()
    }
}

fn storage_path(location: &StorageLocation, path: &str) -> String {
    match location {
        StorageLocation::Local(root) => root.join(path).to_string_lossy().into_owned(),
        StorageLocation::Uri(root) => format!("{}/{path}", root.trim_end_matches('/')),
    }
}
