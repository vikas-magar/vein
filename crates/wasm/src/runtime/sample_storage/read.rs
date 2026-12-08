use bytes::Bytes;
use error::Result;
use futures::{future::BoxFuture, stream::BoxStream};
use storage::{ReadStorage, StorageFileMetadata, StorageObjectPath};

use super::ManifestReadStorage;

impl ReadStorage for ManifestReadStorage {
    fn stat<'a>(
        &'a self,
        path: &'a StorageObjectPath,
    ) -> BoxFuture<'a, Result<StorageFileMetadata>> {
        if let Some(metadata) = self.files.get(path) {
            let metadata = metadata.clone();
            return Box::pin(async move { Ok(metadata) });
        }
        self.inner.stat(path)
    }

    fn read_range<'a>(
        &'a self,
        path: &'a StorageObjectPath,
        range: std::ops::Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes>> {
        self.inner.read_range(path, range)
    }

    fn read_optional<'a>(
        &'a self,
        path: &'a StorageObjectPath,
    ) -> BoxFuture<'a, Result<Option<Bytes>>> {
        if let Some(bytes) = self.manifests.get(path) {
            let bytes = bytes.clone();
            return Box::pin(async move { Ok(Some(bytes)) });
        }
        self.inner.read_optional(path)
    }

    fn list<'a>(
        &'a self,
        prefix: &'a StorageObjectPath,
    ) -> BoxStream<'a, Result<StorageObjectPath>> {
        self.inner.list(prefix)
    }
}