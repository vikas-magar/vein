use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use error::{Result, VeinError};
use parquet_connector::catalog::manifest::{TableManifest, artifact_path, table_manifest_path};
use serde::Deserialize;
use storage::{
    ReadStorage, ReadStorageFactory, StorageFileMetadata, StorageLocation, StorageObjectIdentity,
    StorageObjectPath, StorageObjectVersion,
};

#[path = "sample_storage/read.rs"]
mod read;

#[derive(Clone)]
pub(crate) struct ManifestReadStorage {
    inner: Arc<dyn ReadStorage>,
    fallback: Arc<dyn ReadStorageFactory>,
    location: StorageLocation,
    files: Arc<HashMap<StorageObjectPath, StorageFileMetadata>>,
    manifests: Arc<HashMap<StorageObjectPath, Bytes>>,
}

impl ManifestReadStorage {
    pub(crate) fn open(
        location: StorageLocation,
        manifest: &str,
        fallback: Arc<dyn ReadStorageFactory>,
    ) -> Result<Self> {
        let manifest: SampleManifest = serde_json::from_str(manifest).map_err(|error| {
            VeinError::invalid_input(format!("invalid sample manifest: {error}"))
        })?;
        if manifest.schema_version != 1 || manifest.tables.is_empty() {
            return Err(VeinError::invalid_input(
                "sample manifest version or table list is invalid",
            ));
        }
        let inner = fallback.open(&location)?;
        let mut files = HashMap::new();
        let mut manifests = HashMap::new();
        for (table, metadata) in manifest.tables {
            let manifest_path = table_manifest_path(&table)?;
            if metadata.files.is_empty() {
                return Err(VeinError::invalid_input(format!(
                    "sample table '{table}' has no files"
                )));
            }
            let mut paths = Vec::with_capacity(metadata.files.len());
            let mut table_paths = HashSet::with_capacity(metadata.files.len());
            for file in metadata.files {
                let path = StorageObjectPath::new(file.path);
                if artifact_path(path.as_str()).is_err() {
                    return Err(VeinError::invalid_input(
                        "sample manifest contains an unsafe object path",
                    ));
                }
                if !table_paths.insert(path.clone()) {
                    return Err(VeinError::invalid_input(format!(
                        "duplicate sample path {} in table '{table}'",
                        path.as_str()
                    )));
                }
                let version = StorageObjectVersion {
                    etag: file.etag.map(Arc::from),
                    provider_version: file.version.map(Arc::from),
                    last_modified: None,
                };
                let file_metadata = StorageFileMetadata {
                    identity: StorageObjectIdentity::new(location.clone(), path.clone()),
                    size_bytes: file.size_bytes,
                    version,
                };
                if let Some(existing) = files.get(&path) {
                    if existing != &file_metadata {
                        return Err(VeinError::invalid_input(format!(
                            "conflicting metadata for sample object {}",
                            path.as_str()
                        )));
                    }
                } else {
                    files.insert(path.clone(), file_metadata);
                }
                paths.push(path.as_str().to_owned());
            }
            let table_manifest = TableManifest {
                revision: manifest.revision,
                files: paths,
                statistics: None,
            };
            let bytes = serde_json::to_vec(&table_manifest).map_err(|error| {
                VeinError::internal(format!("encoding sample table manifest: {error}"))
            })?;
            manifests.insert(manifest_path, Bytes::from(bytes));
        }
        Ok(Self {
            inner,
            fallback,
            location,
            files: Arc::new(files),
            manifests: Arc::new(manifests),
        })
    }

    pub(crate) fn location(&self) -> &StorageLocation {
        &self.location
    }
    pub(crate) fn file_count(&self) -> usize {
        self.files.len()
    }
    pub(crate) fn provider_factory(&self) -> Arc<dyn ReadStorageFactory> {
        Arc::clone(&self.fallback)
    }
    pub(crate) fn with_fallback(mut self, fallback: Arc<dyn ReadStorageFactory>) -> Self {
        self.fallback = fallback;
        self
    }
    pub(crate) fn connection_names(&self) -> Vec<String> {
        self.fallback.connection_names()
    }
}

impl ReadStorageFactory for ManifestReadStorage {
    fn open(&self, location: &StorageLocation) -> Result<Arc<dyn ReadStorage>> {
        self.open_with_connection(location, None)
    }

    fn open_with_connection(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
    ) -> Result<Arc<dyn ReadStorage>> {
        if location != &self.location || connection.is_some() {
            return self.fallback.open_with_connection(location, connection);
        }
        Ok(Arc::new(self.clone()))
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
        options: &[(String, String)],
    ) -> Result<Arc<dyn ReadStorage>> {
        if location == &self.location && connection.is_none() && options.is_empty() {
            return Ok(Arc::new(self.clone()));
        }
        self.fallback
            .open_with_options(location, connection, options)
    }

    fn connection_names(&self) -> Vec<String> {
        ManifestReadStorage::connection_names(self)
    }

    fn connection_revision(&self, connection: Option<&str>) -> Option<u64> {
        self.fallback.connection_revision(connection)
    }
}

#[derive(Deserialize)]
struct SampleManifest {
    schema_version: u32,
    revision: u64,
    tables: HashMap<String, SampleTable>,
}

#[derive(Deserialize)]
struct SampleTable {
    files: Vec<SampleFile>,
}

#[derive(Deserialize)]
struct SampleFile {
    path: String,
    size_bytes: u64,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    version: Option<String>,
}

#[cfg(test)]
#[path = "sample_storage_tests.rs"]
mod tests;
