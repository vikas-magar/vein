use super::*;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::StreamReader;

#[test]
fn packets_are_independent_ordered_and_within_the_byte_bound() {
    let values = (0..10_000).map(|i| if i % 7 == 0 { None } else { Some(i as i64) }).collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let view = DataChunkView::from_dense_arrays(vec![Arc::new(Int64Array::from(values.clone()))])
        .unwrap().with_schema(schema.clone()).unwrap();
    let mut cursor = ArrowIpcCursor::from_view(&view, schema, 2048).unwrap();
    let mut actual = Vec::new();
    let mut packet_count = 0;
    while let Some(packet) = cursor.next_packet().unwrap() {
        assert!(packet.bytes.len() <= 2048);
        assert!(packet.rows > 0);
        let reader = StreamReader::try_new(std::io::Cursor::new(packet.bytes), None).unwrap();
        for batch in reader {
            let array = batch.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
            actual.extend(array.iter());
        }
        packet_count += 1;
    }
    assert!(packet_count > 2);
    assert_eq!(actual, values);
}

#[test]
fn empty_result_keeps_schema_and_oversized_rows_fail_explicitly() {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
    let mut cursor = ArrowIpcCursor::empty(Arc::clone(&schema), 2048).unwrap();
    let packet = cursor.next_packet().unwrap().unwrap();
    assert_eq!(packet.rows, 0);
    assert_eq!(StreamReader::try_new(std::io::Cursor::new(packet.bytes), None).unwrap().schema(), schema);
    assert!(cursor.next_packet().unwrap().is_none());

    let large = DataChunkView::from_dense_arrays(vec![Arc::new(StringArray::from(vec!["x".repeat(4096)]))])
        .unwrap().with_schema(schema.clone()).unwrap();
    let mut cursor = ArrowIpcCursor::from_view(&large, schema, 1024).unwrap();
    assert!(cursor.next_packet().unwrap_err().to_string().contains("exceeds"));
}

#[test]
fn large_variable_width_rows_survive_fragmented_packets() {
    let values = (0..24).map(|index| format!("{index}:{}", "v".repeat(1_700))).collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(vec![Field::new("payload", DataType::Utf8, false)]));
    let view = DataChunkView::from_dense_arrays(vec![Arc::new(StringArray::from(values.clone()))])
        .unwrap().with_schema(schema.clone()).unwrap();
    let mut cursor = ArrowIpcCursor::from_view(&view, schema, 4096).unwrap();
    let mut actual = Vec::new();
    let mut packets = 0;
    while let Some(packet) = cursor.next_packet().unwrap() {
        assert!(packet.bytes.len() <= 4096);
        let reader = StreamReader::try_new(std::io::Cursor::new(packet.bytes), None).unwrap();
        for batch in reader {
            let array = batch.unwrap().column(0).as_any().downcast_ref::<StringArray>().unwrap().clone();
            actual.extend(array.iter().map(|value| value.map(str::to_owned)));
        }
        packets += 1;
    }
    assert!(packets > 1);
    assert_eq!(actual, values.iter().map(|value| Some(value.clone())).collect::<Vec<_>>());
}

mod views;
