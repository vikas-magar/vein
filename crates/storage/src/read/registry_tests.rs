use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt;

use super::{ConnectionRegistry, ProviderOptionValue, ReadStorage, ReadStorageFactory, StorageLocation, StorageObjectPath};
use crate::memory::MemoryReadStorageFactory;

struct TestFactory {
    storage: Arc<dyn ReadStorage>,
}

impl ReadStorageFactory for TestFactory {
    fn open(&self, _location: &StorageLocation) -> error::Result<Arc<dyn ReadStorage>> {
        Ok(Arc::clone(&self.storage))
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        _connection: Option<&str>,
        options: &[(String, String)],
    ) -> error::Result<Arc<dyn ReadStorage>> {
        if options.iter().any(|(key, value)| key == "reject" && value == "true") {
            return Err(error::VeinError::invalid_input("test provider rejected options"));
        }
        self.open(location)
    }
}

fn registry() -> ConnectionRegistry {
    let base = StorageLocation::uri("memory://base");
    let memory = MemoryReadStorageFactory::new(base.clone(), [
        (StorageObjectPath::new("nation/a.parquet"), Bytes::from_static(b"a")),
        (StorageObjectPath::new("national/sibling.parquet"), Bytes::from_static(b"b")),
    ]).unwrap().open(&base).unwrap();
    ConnectionRegistry::new(Arc::new(TestFactory { storage: memory }))
}

#[tokio::test]
async fn named_handles_are_scoped_by_segment_and_filter_listing() {
    let registry = registry();
    registry.create(
        "tpch",
        StorageLocation::uri("memory://bucket/tpch/nation"),
        Vec::new(),
        false,
    ).unwrap();
    let location = StorageLocation::uri("memory://bucket/tpch");
    let storage = registry.open_with_connection(&location, Some("tpch")).unwrap();
    let allowed = StorageObjectPath::new("nation/a.parquet");
    assert_eq!(storage.read_range(&allowed, 0..1).await.unwrap().as_ref(), b"a");
    assert!(storage.stat(&StorageObjectPath::new("national/sibling.parquet")).await.is_err());
    assert!(storage.stat(&StorageObjectPath::new("nation/../national/sibling.parquet")).await.is_err());
    let listed = storage.list(&StorageObjectPath::new("")).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(listed, [allowed]);
}

#[test]
fn mutable_connections_advance_cache_revision_and_reject_unsafe_paths() {
    let registry = registry();
    registry.create("tpch", StorageLocation::uri("memory://bucket/tpch"), Vec::new(), false).unwrap();
    let initial = registry.connection_revision(Some("tpch")).unwrap();
    registry.create("tpch", StorageLocation::uri("memory://bucket/tpch"), Vec::new(), true).unwrap();
    let replaced = registry.connection_revision(Some("tpch")).unwrap();
    assert!(replaced > initial);
    assert!(registry.resolve("tpch", "../escape").is_err());
    assert!(registry.resolve("tpch", "").is_ok());
    assert!(registry.resolve("tpch", "nation/").is_ok());
    assert!(registry.resolve("tpch", "nation//").is_err());
    registry.drop_connection("tpch").unwrap();
    assert!(registry.connection_revision(Some("tpch")).is_none());
}

#[test]
fn file_uri_creates_a_native_local_root() {
    let root = tempfile::tempdir().unwrap();
    let uri = url::Url::from_directory_path(root.path()).unwrap().to_string();
    let registry = registry();
    registry.create_uri("local", &uri, Vec::new(), false).unwrap();
    assert_eq!(registry.connections().unwrap()[0].root, StorageLocation::local(root.path().canonicalize().unwrap()));
}

#[cfg(unix)]
#[test]
fn local_connection_roots_compare_through_symlink_aliases() {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("target");
    std::fs::create_dir(&target).unwrap();
    let alias = temp.path().join("alias");
    symlink(&target, &alias).unwrap();
    let registry = registry();
    registry.create("local", StorageLocation::local(&target), Vec::new(), false).unwrap();
    assert!(registry.open_with_connection(&StorageLocation::local(alias), Some("local")).is_ok());
}

#[test]
fn failed_replacement_keeps_the_existing_connection() {
    let registry = registry();
    let root = StorageLocation::uri("memory://bucket/current");
    registry.create("warehouse", root.clone(), Vec::new(), false).unwrap();
    let revision = registry.connection_revision(Some("warehouse")).unwrap();
    let replacement = registry.create(
        "warehouse",
        StorageLocation::uri("memory://bucket/replacement"),
        vec![("reject".into(), "true".into())],
        true,
    );
    assert!(replacement.is_err());
    assert_eq!(registry.connection_revision(Some("warehouse")), Some(revision));
    assert_eq!(registry.connections().unwrap()[0].root, root);
}

#[test]
fn session_secrets_resolve_only_for_provider_open_and_advance_revisions() {
    let registry = registry();
    registry.set_secret("access_key", "false").unwrap();
    assert_eq!(registry.lookup_secret("access_key").unwrap(), "false");
    let names = registry.secret_names().unwrap();
    assert_eq!(names, ["access_key"]);
    let missing = registry.create_with_options(
        "missing",
        StorageLocation::uri("memory://bucket/missing"),
        vec![("reject".into(), ProviderOptionValue::SecretRef("not_set".into()))],
        false,
    ).err().expect("missing secret reference is rejected");
    assert!(!missing.to_string().contains("false"));
    registry.create_with_options(
        "private",
        StorageLocation::uri("memory://bucket/private"),
        vec![("reject".into(), ProviderOptionValue::SecretRef("access_key".into()))],
        false,
    ).unwrap();
    let before_rotation = registry.connection_revision(Some("private")).unwrap();
    registry.set_secret("access_key", "true").unwrap();
    assert!(registry.connection_revision(Some("private")).unwrap() > before_rotation);
    let err = registry.open_with_connection(&StorageLocation::uri("memory://bucket/private"), Some("private")).err().expect("rotated secret reaches provider validation");
    assert!(!err.to_string().contains("true"));
    registry.remove_secret("access_key").unwrap();
    assert!(registry.open_with_connection(&StorageLocation::uri("memory://bucket/private"), Some("private")).is_err());
}
