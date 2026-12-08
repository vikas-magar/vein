use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use error::{Result, VeinError};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};

use super::{ReadStorage, StorageFileMetadata, StorageObjectPath};

pub(super) struct ScopedReadStorage {
    inner: Arc<dyn ReadStorage>,
    prefix: Option<StorageObjectPath>,
    revision: Option<u64>,
}

impl ScopedReadStorage {
    pub(super) fn new(
        inner: Arc<dyn ReadStorage>,
        prefix: Option<StorageObjectPath>,
        revision: Option<u64>,
    ) -> Self {
        Self { inner, prefix, revision }
    }

    fn check(&self, path: &StorageObjectPath) -> Result<()> {
        let value = path.as_str();
        if !is_safe_relative(value, false) {
            return Err(VeinError::invalid_input("unsafe relative storage path"));
        }
        if let Some(prefix) = &self.prefix {
            if !within(value, prefix.as_str()) {
                return Err(VeinError::invalid_input(
                    "storage path is outside the configured connection root",
                ));
            }
        }
        Ok(())
    }
}

impl ReadStorage for ScopedReadStorage {
    fn connection_revision(&self) -> Option<u64> {
        self.revision
    }

    fn stat<'a>(
        &'a self,
        path: &'a StorageObjectPath,
    ) -> BoxFuture<'a, Result<StorageFileMetadata>> {
        Box::pin(async move {
            self.check(path)?;
            self.inner.stat(path).await
        })
    }

    fn read_range<'a>(
        &'a self,
        path: &'a StorageObjectPath,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            self.check(path)?;
            self.inner.read_range(path, range).await
        })
    }

    fn read_optional<'a>(
        &'a self,
        path: &'a StorageObjectPath,
    ) -> BoxFuture<'a, Result<Option<Bytes>>> {
        Box::pin(async move {
            self.check(path)?;
            self.inner.read_optional(path).await
        })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a StorageObjectPath,
    ) -> BoxStream<'a, Result<StorageObjectPath>> {
        if !is_safe_relative(prefix.as_str(), true) {
            return Box::pin(stream::once(async {
                Err(VeinError::invalid_input("unsafe relative storage prefix"))
            }));
        }
        let Some(scope_path) = self.prefix.as_ref() else {
            return self.inner.list(prefix);
        };
        let requested = prefix.as_str().trim_end_matches('/');
        let scope = scope_path.as_str().trim_end_matches('/');
        let listing = if requested.is_empty() {
            scope_path
        } else if below(scope, requested) {
            scope_path
        } else if requested == scope || below(requested, scope) {
            prefix
        } else {
            return Box::pin(stream::empty());
        };
        let scope = scope.to_owned();
        Box::pin(self.inner.list(&listing).try_filter(move |path| {
            futures::future::ready(visible_in_scope(path.as_str(), &scope))
        }))
    }
}

fn is_safe_relative(path: &str, allow_empty: bool) -> bool {
    let path = path.trim_end_matches('/');
    if path.is_empty() {
        return allow_empty;
    }
    if path.starts_with('/') || path.contains('\\') {
        return false;
    }
    path.split('/').all(safe_component)
}

fn safe_component(part: &str) -> bool {
    if part.is_empty() || part == "." || part == ".." {
        return false;
    }
    !part.contains("://")
}

fn visible_in_scope(path: &str, scope: &str) -> bool {
    if !is_safe_relative(path, false) {
        return false;
    }
    within(path, scope)
}

fn within(path: &str, prefix: &str) -> bool {
    if path == prefix {
        return true;
    }
    below(path, prefix)
}

fn below(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|tail| tail.starts_with('/'))
}
