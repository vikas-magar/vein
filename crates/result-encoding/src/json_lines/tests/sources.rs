use super::*;

use arrow::array::{Date32Array, StringArray};
use exec::pipeline::{RowMapping, SourceRow, ViewColumn};

#[test]
fn multiple_sources_and_outer_nulls_keep_view_lineage() {
    let sources: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![11, 12])),
        Arc::new(Int64Array::from(vec![21, 22])),
    ];
    let mapping = Arc::new(RowMapping::new(Arc::from(vec![2, 2]), vec![
        Some(SourceRow::new(1, 1).unwrap()), None,
        Some(SourceRow::new(0, 0).unwrap()), Some(SourceRow::new(1, 1).unwrap()),
    ]).unwrap());
    let column = ViewColumn::new(sources.clone(), DataType::Int64, mapping).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
    let view = DataChunkView::new(4, vec![column], SelectionVector::new_dense(4)).unwrap()
        .with_schema(Arc::clone(&schema)).unwrap();
    let mut output = Vec::new();
    let mut writer = JsonLinesWriter::new(&mut output);
    writer.write_view_batch(&view).unwrap();
    let actual = String::from_utf8(output).unwrap();
    assert!(actual.contains("{\"vein_col_0\":22}\n{\"vein_col_0\":null}\n"));
    assert!(Arc::ptr_eq(view.resolve(0, 0).unwrap().unwrap().0, &sources[1]));
}

#[test]
fn json_encoding_matches_arrow_for_strings_dates_and_nonfinite_numbers() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("a\"b\n"), Some("é"), None])),
        Arc::new(Date32Array::from(vec![Some(0), None, Some(1)])),
        Arc::new(Float64Array::from(vec![f64::NAN, f64::INFINITY, -0.0])),
    ];
    let schema = Arc::new(Schema::new(columns.iter().enumerate()
        .map(|(i, array)| Field::new(format!("vein_col_{i}"), array.data_type().clone(), true))
        .collect::<Vec<_>>()));
    let batch = arrow::record_batch::RecordBatch::try_new(Arc::clone(&schema), columns.clone()).unwrap();
    let mut expected = Vec::new();
    let mut reference = arrow::json::writer::WriterBuilder::new().with_explicit_nulls(true)
        .build::<_, arrow::json::writer::LineDelimited>(&mut expected);
    reference.write(&batch).unwrap();
    reference.finish().unwrap();
    let view = DataChunkView::from_dense_arrays(columns).unwrap().with_schema(schema).unwrap();
    let mut actual = Vec::new();
    let mut writer = JsonLinesWriter::new(&mut actual);
    writer.write_view_batch(&view).unwrap();
    let rows = actual.splitn(2, |byte| *byte == b'\n').nth(1).unwrap();
    assert_eq!(rows, expected);
}

#[test]
fn schema_header_is_written_for_empty_results_and_schema_drift_fails() {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
    let mut output = Vec::new();
    let mut writer = JsonLinesWriter::new(&mut output);
    writer.begin_result(&schema).unwrap();
    writer.finish().unwrap();
    let changed_schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Utf8, true)]));
    assert!(writer.begin_result(&changed_schema).is_err());
    drop(writer);
    let header: serde_json::Value = serde_json::from_slice(output.strip_suffix(b"\n").unwrap()).unwrap();
    assert_eq!(header["kind"], "schema");
}

#[test]
fn writer_propagates_output_failures() {
    struct Fails;
    impl std::io::Write for Fails {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("output unavailable"))
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let view = DataChunkView::from_dense_arrays(vec![Arc::new(Int64Array::from(vec![1]))])
        .unwrap().with_schema(schema).unwrap();
    let mut writer = JsonLinesWriter::new(Fails);
    assert!(writer.write_view_batch(&view).is_err());
}
