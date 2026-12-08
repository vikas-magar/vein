use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture, stream::BoxStream};
use parquet_connector::catalog::manifest::table_manifest_path;
use storage::{
    ReadStorage, ReadStorageFactory, StorageFileMetadata, StorageLocation, StorageObjectPath,
};

use super::ManifestReadStorage;

#[derive(Default)]
struct Fallback {
    opens: Mutex<Vec<(StorageLocation, Option<String>)>>,
}

impl ReadStorageFactory for Fallback {
    fn open(&self, location: &StorageLocation) -> error::Result<Arc<dyn ReadStorage>> {
        self.open_with_connection(location, None)
    }

    fn open_with_connection(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
    ) -> error::Result<Arc<dyn ReadStorage>> {
        self.opens.lock().unwrap().push((location.clone(), connection.map(str::to_owned)));
        if connection.is_some_and(|name| name != "tpch") {
            return Err(error::VeinError::unsupported("unknown connection", None));
        }
        Ok(Arc::new(NoListingStorage))
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
        options: &[(String, String)],
    ) -> error::Result<Arc<dyn ReadStorage>> {
        if !options.is_empty() {
            self.opens.lock().unwrap().push((
                location.clone(),
                connection.map(str::to_owned),
            ));
            return Err(error::VeinError::unsupported("provider override", None));
        }
        self.open_with_connection(location, connection)
    }

    fn connection_names(&self) -> Vec<String> {
        vec!["tpch".to_owned()]
    }
}

struct NoListingStorage;

impl ReadStorage for NoListingStorage {
    fn stat<'a>(
        &'a self,
        _path: &'a StorageObjectPath,
    ) -> BoxFuture<'a, error::Result<StorageFileMetadata>> {
        Box::pin(async { Err(error::VeinError::unsupported("not found", None)) })
    }

    fn read_range<'a>(
        &'a self,
        _path: &'a StorageObjectPath,
        _range: std::ops::Range<u64>,
    ) -> BoxFuture<'a, error::Result<Bytes>> {
        Box::pin(async { Err(error::VeinError::unsupported("not found", None)) })
    }

    fn list<'a>(
        &'a self,
        _prefix: &'a StorageObjectPath,
    ) -> BoxStream<'a, error::Result<StorageObjectPath>> {
        Box::pin(futures::stream::once(async {
            Err(error::VeinError::unsupported("ListBucket denied", None))
        }))
    }
}

fn adapter(fallback: Arc<Fallback>) -> ManifestReadStorage {
    ManifestReadStorage::open(
        StorageLocation::uri("s3://bucket/tpch"),
        r#"{"schema_version":1,"revision":1,"tables":{"nation":{"files":[
            {"path":"nation/nation.1.parquet","size_bytes":12}
        ]}}}"#,
        fallback,
    )
    .unwrap()
}

#[tokio::test]
async fn manifest_catalog_metadata_remains_available_while_listing_uses_the_provider() {
    let fallback = Arc::new(Fallback::default());
    let adapter = adapter(Arc::clone(&fallback));
    let root = StorageLocation::uri("s3://bucket/tpch");
    let storage = adapter
        .open(&root)
        .unwrap();

    let table_manifest = table_manifest_path("nation").unwrap();
    assert!(storage.read_optional(&table_manifest).await.unwrap().is_some());
    let table_prefix = StorageObjectPath::new("nation");
    assert!(storage
        .list(&table_prefix)
        .next()
        .await
        .unwrap()
        .is_err());
    assert_eq!(fallback.opens.lock().unwrap().len(), 1);
}

#[test]
fn raw_provider_factory_handles_named_and_overridden_locations() {
    let fallback = Arc::new(Fallback::default());
    let adapter = adapter(Arc::clone(&fallback));
    let root = StorageLocation::uri("s3://bucket/tpch");

    let provider = adapter.provider_factory();
    assert!(provider.open_with_connection(&root, Some("tpch")).is_ok());
    assert!(adapter.open_with_connection(&root, Some("tpch")).is_ok());
    assert!(adapter
        .open_with_options(&root, None, &[("region".into(), "x".into())])
        .is_err());
    assert!(adapter.open_with_connection(&root, Some("other")).is_err());
    assert!(adapter
        .open(&StorageLocation::uri("s3://other-bucket/tpch"))
        .is_ok());
    assert_eq!(
        fallback.opens.lock().unwrap().as_slice(),
        &[
            (root.clone(), None),
            (root.clone(), Some("tpch".into())),
            (root.clone(), Some("tpch".into())),
            (root.clone(), None),
            (root.clone(), Some("other".into())),
            (StorageLocation::uri("s3://other-bucket/tpch"), None),
        ]
    );
}
