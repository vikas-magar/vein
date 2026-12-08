use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use error::{Result, VeinError};
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};

use super::{StorageFileMetadata, StorageLocation, StorageObjectPath};

/// Read-only access to objects under one storage root.
///
/// Range reads return owned byte handles. Implementations may choose buffering,
/// mapping, or provider-specific transfer strategies behind this contract.
pub trait ReadStorage: Send + Sync {
    /// Returns the immutable named-connection generation captured by this handle, when available.
    fn connection_revision(&self) -> Option<u64> {
        None
    }

    /// Reads object metadata without transferring its contents.
    fn stat<'a>(&'a self, path: &'a StorageObjectPath) -> BoxFuture<'a, Result<StorageFileMetadata>>;

    /// Reads the half-open byte range from a root-relative object path.
    fn read_range<'a>(
        &'a self,
        path: &'a StorageObjectPath,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes>>;

    /// Reads a small complete object when it exists, returning `None` only for a missing object.
    ///
    /// The default uses the storage metadata and range APIs. Backends may override it when their
    /// native read operation can provide a stronger atomic snapshot for objects that can change.
    fn read_optional<'a>(
        &'a self,
        path: &'a StorageObjectPath,
    ) -> BoxFuture<'a, Result<Option<Bytes>>> {
        Box::pin(async move {
            let metadata = match self.stat(path).await {
                Ok(metadata) => metadata,
                Err(VeinError::NotFound(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
            self.read_range(path, 0..metadata.size_bytes)
                .await
                .map(Some)
        })
    }

    /// Streams root-relative object paths recursively beneath `prefix`.
    ///
    /// Backends without listing support return one `Unsupported` error item.
    fn list<'a>(&'a self, _prefix: &'a StorageObjectPath) -> BoxStream<'a, Result<StorageObjectPath>> {
        Box::pin(stream::once(async {
            Err(VeinError::unsupported(
                "storage backend does not support object listing",
                None,
            ))
        }))
    }
}

/// Opens a backend handle rooted at a catalog-resolved storage location.
pub trait ReadStorageFactory: Send + Sync {
    /// Opens a shared read handle for `location`.
    fn open(&self, location: &StorageLocation) -> Result<Arc<dyn ReadStorage>>;

    /// Opens a shared read handle using a configured, named provider connection.
    ///
    /// Factories that do not manage named connections reject a supplied name
    /// instead of silently falling back to their default provider.
    fn open_with_connection(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
    ) -> Result<Arc<dyn ReadStorage>> {
        if let Some(connection) = connection {
            return Err(VeinError::unsupported(
                format!("storage connection '{connection}' is not configured"),
                None,
            ));
        }
        self.open(location)
    }

    /// Opens a location with a named connection and safe query-level options.
    fn open_with_options(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
        options: &[(String, String)],
    ) -> Result<Arc<dyn ReadStorage>> {
        if !options.is_empty() {
            return Err(VeinError::unsupported(
                "storage provider does not accept query-level options",
                None,
            ));
        }
        self.open_with_connection(location, connection)
    }

    /// Lists configured connection names for SQL-console discovery.
    fn connection_names(&self) -> Vec<String> {
        Vec::new()
    }

    /// Returns a cache generation for a named connection when its configuration is stable.
    ///
    /// Factories with replaceable connections must change the value whenever a connection is
    /// created, replaced, or removed. Returning `None` disables handle caching for that name.
    fn connection_revision(&self, connection: Option<&str>) -> Option<u64> {
        if connection.is_none() { Some(0) } else { None }
    }
}
