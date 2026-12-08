use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use catalog::DataFileFormatId;
use common::{Result, VeinError};
use exec::operators::source::scan::{ScanCursor, ScanProvider, ScanRequest};
use exec::pipeline::arrow_adapter::from_record_batch;
use futures::TryStreamExt;
use storage::{StorageFileMetadata, StorageObjectPath};

const BATCH_SIZE: usize = 128;
pub(super) const FORMAT: &str = "vein.files";

pub(super) fn schema() -> Schema {
    Schema::new(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("size_bytes", DataType::UInt64, false),
        Field::new("modified_at", DataType::Int64, true),
    ])
}

/// Exposes storage metadata as an ordinary scan without reading file payloads.
pub struct FileListingScanProvider(DataFileFormatId);

impl Default for FileListingScanProvider {
    fn default() -> Self {
        Self(DataFileFormatId::new(FORMAT))
    }
}

impl ScanProvider for FileListingScanProvider {
    fn format_id(&self) -> &DataFileFormatId { &self.0 }

    fn open<'a>(&'a self, request: ScanRequest<'a>) -> ScanCursor<'a> {
        Box::pin(async_stream::try_stream! {
            let schema = Arc::new(request.projected.to_arrow());
            for file in request.files {
                let path = StorageObjectPath::new(file.relative.as_str());
                let mut entries = request.storage.list(&path)
                    .map_ok(|path| async move { request.storage.stat(&path).await })
                    .try_buffered(8);
                let mut rows = Vec::with_capacity(BATCH_SIZE);
                while let Some(entry) = entries.try_next().await? {
                    rows.push(entry);
                    if rows.len() == BATCH_SIZE {
                        yield from_record_batch(to_batch(&rows, &schema)?)?;
                        rows.clear();
                    }
                }
                if !rows.is_empty() {
                    yield from_record_batch(to_batch(&rows, &schema)?)?;
                }
            }
        })
    }
}

fn to_batch(rows: &[StorageFileMetadata], schema: &Arc<Schema>) -> Result<RecordBatch> {
    let columns = schema.fields().iter().map(|field| -> Result<ArrayRef> {
        Ok(match field.name().as_str() {
            "path" => Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.identity.path().as_str()))),
            "size_bytes" => Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.size_bytes))),
            "modified_at" => Arc::new(Int64Array::from_iter(rows.iter().map(|row| {
                row.version.last_modified.and_then(|stamp| i64::try_from(stamp.unix_nanos() / 1_000_000).ok())
            }))),
            _ => return Err(VeinError::internal("unknown file listing column")),
        })
    }).collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(|error| VeinError::internal(format!("building file listing batch: {error}")))
}
