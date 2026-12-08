use super::*;

use arrow::array::{ArrayRef, Decimal128Array, Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use common::arrow::SelectionVector;

fn result_view(schema: SchemaRef, columns: Vec<ArrayRef>, rows: Vec<u32>) -> DataChunkView {
    DataChunkView::from_selected_arrays(columns, SelectionVector::new_sparse(rows))
        .expect("valid view").with_schema(schema).expect("valid result view")
}

#[test]
fn json_lines_encode_sparse_rows_and_typed_nulls() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Decimal128(8, 2), true),
        Field::new("value", DataType::Float64, true),
    ]));
    let decimal: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(1234), None, Some(-25)])
        .with_precision_and_scale(8, 2).unwrap());
    let float: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.25), None, Some(-0.5)]));
    let view = result_view(schema, vec![decimal, float], vec![2, 1, 0]);
    let mut output = Vec::new();
    let mut writer = JsonLinesWriter::new(&mut output);
    writer.write_view_batch(&view).unwrap();
    writer.finish().unwrap();
    let lines = String::from_utf8(output).unwrap();
    let rows = lines.lines().collect::<Vec<_>>();
    assert_eq!(rows.len(), 4);
    let header: serde_json::Value = serde_json::from_str(rows[0]).unwrap();
    assert_eq!(header["fields"][0]["data_type"], "Decimal128(8, 2)");
    assert_eq!(rows[1], r#"{"vein_col_0":-0.25,"vein_col_1":-0.5}"#);
    assert_eq!(rows[2], r#"{"vein_col_0":null,"vein_col_1":null}"#);
    assert_eq!(rows[3], r#"{"vein_col_0":12.34,"vein_col_1":1.25}"#);
}

#[test]
fn encoder_reuses_source_for_contiguous_and_repeated_mappings() {
    let source: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
    for rows in [vec![0, 1, 2], vec![2, 0, 2, 1]] {
        let view = result_view(Arc::clone(&schema), vec![Arc::clone(&source)], rows.clone());
        let mut output = Vec::new();
        let mut writer = JsonLinesWriter::new(&mut output);
        writer.write_view_batch(&view).unwrap();
        writer.finish().unwrap();
        assert_eq!(String::from_utf8(output).unwrap().lines().count(), rows.len() + 1);
        assert!(Arc::ptr_eq(view.resolve(0, 0).unwrap().unwrap().0, &source));
    }
}

mod sources;
