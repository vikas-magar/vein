use std::sync::Arc;
use std::path::Path;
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

fn split_object_url(url: &str) -> Result<(StorageLocation, StorageObjectPath, bool)> {
    if !url.contains("://") {
        return split_local_path(url);
    }
    let (scheme, rest) = url.split_once("://")
        .ok_or_else(|| VeinError::invalid_input("external source must be a provider URI"))?;
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let (authority, path) = rest.split_at(authority_end);
    if authority.contains('?') || authority.contains('#') {
        return Err(VeinError::invalid_input("external source authority cannot contain a query or fragment"));
    }
    let has_trailing_slash = path.ends_with('/');
    let path = path.trim_matches('/');
    if authority.is_empty() || path.is_empty() {
        return Err(VeinError::invalid_input("external source URI must identify one object"));
    }
    if path.contains('?') || path.contains('#') {
        return Err(VeinError::invalid_input("external source URI cannot contain a query or fragment"));
    }
    let (parent, file) = path.rsplit_once('/').unwrap_or(("", path));
    let is_parquet_file = !has_trailing_slash && file.to_ascii_lowercase().ends_with(".parquet");
    let is_s3_prefix = scheme == "s3" && !is_parquet_file;
    if !is_parquet_file && !is_s3_prefix {
        return Err(VeinError::unsupported("external object URL must identify a Parquet file", None));
    }
    let root = if parent.is_empty() { format!("{scheme}://{authority}") }
        else { format!("{scheme}://{authority}/{parent}") };
    Ok((StorageLocation::uri(root), StorageObjectPath::new(file), is_s3_prefix))
}

fn split_local_path(path: &str) -> Result<(StorageLocation, StorageObjectPath, bool)> {
    let path = Path::new(path);
    let file = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| VeinError::invalid_input("external local path must identify a UTF-8 file"))?;
    if !file.to_ascii_lowercase().ends_with(".parquet") {
        return Err(VeinError::unsupported(
            "external object URL must identify a Parquet file",
            None,
        ));
    }
    let root = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    Ok((StorageLocation::local(root), StorageObjectPath::new(file), false))
}

#[cfg(test)]
mod tests {
    use super::split_object_url;
    use std::sync::Arc;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use binder::ExternalSourceResolver;
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use storage::{StorageLocation, StorageObjectPath};
    use storage::memory::MemoryReadStorageFactory;
    use super::ParquetExternalSourceResolver;

    #[test]
    fn s3_urls_distinguish_objects_from_prefixes() {
        assert_eq!(
            split_object_url("s3://bucket/events/part.parquet").unwrap(),
            (StorageLocation::uri("s3://bucket/events"), StorageObjectPath::new("part.parquet"), false),
        );
        assert_eq!(
            split_object_url("s3://bucket/events/").unwrap(),
            (StorageLocation::uri("s3://bucket"), StorageObjectPath::new("events"), true),
        );
        assert!(split_object_url("s3://bucket/dataset.parquet/").unwrap().2);
        assert!(split_object_url("https://bucket/events/").is_err());
        assert!(split_object_url("s3://bucket/events?version=1").is_err());
        assert!(split_object_url("s3://bucket/events#latest").is_err());
        assert!(split_object_url("S3://bucket/events/").is_err());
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
    async fn s3_prefix_resolves_sorted_parquet_files_without_sibling_objects() {
        let location = StorageLocation::uri("s3://bucket");
        let data = parquet_bytes();
        let factory = MemoryReadStorageFactory::new(location.clone(), [
            (StorageObjectPath::new("dataset/z.parquet"), data.clone()),
            (StorageObjectPath::new("dataset/a.parquet"), data),
            (StorageObjectPath::new("dataset-extra/sibling.parquet"), parquet_bytes()),
        ]).expect("memory storage");
        let resolver = ParquetExternalSourceResolver::new(Arc::new(factory));
        let metadata = resolver.resolve("s3://bucket/dataset/", &[]).await.expect("resolve prefix");
        assert_eq!(metadata.files, [
            "s3://bucket/dataset/a.parquet",
            "s3://bucket/dataset/z.parquet",
        ]);
    }
}
