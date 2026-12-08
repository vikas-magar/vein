use std::ops::Range;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use binder::ExternalSourceResolver;
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::ArrowWriter;
use storage::{
    ReadStorage, ReadStorageFactory, StorageFileMetadata, StorageLocation, StorageObjectPath,
};
use storage::memory::MemoryReadStorageFactory;

use super::{ParquetExternalSourceResolver, split_object_url};

#[test]
fn generic_uris_distinguish_object_and_prefix_roots() {
    assert_eq!(
        split_object_url("gs://bucket/events/part.parquet").unwrap(),
        (
            StorageLocation::uri("gs://bucket/events"),
            StorageObjectPath::new("part.parquet"),
            false,
        ),
    );
    assert_eq!(
        split_object_url("azblob://container/events/").unwrap(),
        (
            StorageLocation::uri("azblob://container"),
            StorageObjectPath::new("events"),
            true,
        ),
    );
    assert_eq!(
        split_object_url("https://host/events/part.parquet").unwrap(),
        (
            StorageLocation::uri("https://host/events"),
            StorageObjectPath::new("part.parquet"),
            false,
        ),
    );
    assert!(split_object_url("https://host/events?sig=redacted").is_err());
    assert!(split_object_url("https://user:password@host/events/file.parquet").is_err());
    assert!(split_object_url("gs://bucket/events/%2E%2E/secret.parquet").is_err());
}

#[test]
fn file_uris_and_local_paths_keep_native_path_semantics() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("part.parquet");
    let uri = url::Url::from_file_path(&file).unwrap().to_string();
    assert_eq!(
        split_object_url(&uri).unwrap(),
        (
            StorageLocation::local(temp.path()),
            StorageObjectPath::new("part.parquet"),
            false,
        ),
    );
    assert_eq!(
        split_object_url("relative/events/").unwrap(),
        (
            StorageLocation::local("relative"),
            StorageObjectPath::new("events"),
            true,
        ),
    );
}

fn parquet_bytes() -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
        .expect("valid batch");
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("writer");
    writer.write(&batch).expect("write batch");
    Bytes::from(writer.into_inner().expect("finish parquet"))
}

#[tokio::test]
async fn non_s3_provider_uri_resolves_explicit_objects_and_listable_prefixes() {
    let object_root = StorageLocation::uri("gs://bucket/dataset");
    let object_factory = MemoryReadStorageFactory::new(
        object_root.clone(),
        [(StorageObjectPath::new("part.parquet"), parquet_bytes())],
    )
    .expect("object factory");
    let object_resolver = ParquetExternalSourceResolver::new(Arc::new(object_factory));
    let object = object_resolver.resolve("gs://bucket/dataset/part.parquet", &[]).await
        .expect("non-S3 object source");
    assert_eq!(object.files, ["gs://bucket/dataset/part.parquet"]);

    let prefix_root = StorageLocation::uri("azblob://container");
    let prefix_factory = MemoryReadStorageFactory::new(
        prefix_root.clone(),
        [
            (StorageObjectPath::new("dataset/a.parquet"), parquet_bytes()),
            (StorageObjectPath::new("dataset-extra/sibling.parquet"), parquet_bytes()),
        ],
    )
    .expect("prefix factory");
    let prefix_resolver = ParquetExternalSourceResolver::new(Arc::new(prefix_factory));
    let prefix = prefix_resolver.resolve("azblob://container/dataset/", &[]).await
        .expect("non-S3 listing prefix");
    assert_eq!(prefix.files, ["azblob://container/dataset/a.parquet"]);
}

struct NoListStorage;

impl ReadStorage for NoListStorage {
    fn stat<'a>(&'a self, _path: &'a StorageObjectPath) -> BoxFuture<'a, error::Result<StorageFileMetadata>> {
        Box::pin(async { Err(error::VeinError::not_found("unused test object")) })
    }

    fn read_range<'a>(&'a self, _path: &'a StorageObjectPath, _range: Range<u64>) -> BoxFuture<'a, error::Result<Bytes>> {
        Box::pin(async { Err(error::VeinError::unsupported("unused test read", None)) })
    }
}

struct NoListFactory;

impl ReadStorageFactory for NoListFactory {
    fn open(&self, _location: &StorageLocation) -> error::Result<Arc<dyn ReadStorage>> {
        Ok(Arc::new(NoListStorage))
    }
}

#[tokio::test]
async fn prefix_source_on_non_listing_provider_returns_unsupported() {
    let resolver = ParquetExternalSourceResolver::new(Arc::new(NoListFactory));
    let error = match resolver.resolve("https://host/dataset/", &[]).await {
        Err(error) => error,
        Ok(_) => panic!("HTTP-like provider must reject listing prefixes"),
    };
    assert!(error.to_string().contains("does not support object listing"));
}
