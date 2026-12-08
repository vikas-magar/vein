use super::*;

use arrow::array::{Array, ArrayRef, DictionaryArray, Int8Array, StringArray};
use arrow::datatypes::Int8Type;
use common::arrow::SelectionVector;

#[test]
fn sparse_view_gathers_only_the_packet_window_and_preserves_order() {
    let source: ArrayRef = Arc::new(Int64Array::from((0..100).collect::<Vec<_>>()));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let view = DataChunkView::from_selected_arrays(vec![Arc::clone(&source)],
                                                   SelectionVector::new_sparse(vec![99, 2, 51, 4, 5, 6])).unwrap()
        .with_schema(Arc::clone(&schema)).unwrap();
    let mut cursor = ArrowIpcCursor::from_view(&view, schema, 1040).unwrap();
    let packet = cursor.next_packet().unwrap().unwrap();
    assert!(packet.rows > 0 && packet.rows < view.num_rows());
    assert_eq!(packet.materialization.gathered_columns, 1);
    assert!(Arc::ptr_eq(view.resolve(0, 0).unwrap().unwrap().0, &source));
    let mut reader = StreamReader::try_new(std::io::Cursor::new(packet.bytes), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    let output = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(output.value(0), 99);
    assert_eq!(output.value(1), 2);
}

#[test]
fn packet_cursor_retains_the_reference_backed_view_across_fetch_turns() {
    let source: ArrayRef = Arc::new(Int64Array::from(vec![11, 22, 33]));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let mut cursor = {
        let view = DataChunkView::from_dense_arrays(vec![Arc::clone(&source)])
            .unwrap().with_schema(Arc::clone(&schema)).unwrap();
        ArrowIpcCursor::from_view(&view, schema, 4096).unwrap()
    };
    let packet = cursor.next_packet().unwrap().unwrap();
    let mut reader = StreamReader::try_new(std::io::Cursor::new(packet.bytes), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    let output = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(output.values(), &[11, 22, 33]);
    assert!(cursor.next_packet().unwrap().is_none());
}

#[test]
fn dictionary_columns_round_trip_with_dictionary_type() {
    let dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0), Some(1), Some(0)]),
        Arc::new(StringArray::from(vec!["MAIL", "SHIP"])),
    ).unwrap();
    let data_type = dictionary.data_type().clone();
    let schema = Arc::new(Schema::new(vec![Field::new("mode", data_type.clone(), false)]));
    let view = DataChunkView::from_dense_arrays(vec![Arc::new(dictionary) as ArrayRef])
        .unwrap().with_schema(Arc::clone(&schema)).unwrap();
    let mut cursor = ArrowIpcCursor::from_view(&view, schema, 8192).unwrap();
    let packet = cursor.next_packet().unwrap().unwrap();
    let mut reader = StreamReader::try_new(std::io::Cursor::new(packet.bytes), None).unwrap();
    assert_eq!(reader.schema().field(0).data_type(), &data_type);
    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 3);
}
