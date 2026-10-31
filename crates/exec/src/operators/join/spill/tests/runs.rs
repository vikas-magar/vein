use arrow::array::Int64Array;

use super::support::{expected_hashes, schema, source_run, tracker, view};
use crate::operators::join::JoinKeys;
use crate::operators::join::spill::{JoinSpillWriter, open_reader};

#[test]
fn ipc_run_round_trips_payload_and_canonical_hashes() {
    let tracker = tracker();
    let schema = schema();
    let input = view(&[4, 9, 4]);
    let expected_hashes = expected_hashes(&[4, 9, 4]);
    let mut writer = JoinSpillWriter::new(tracker, schema.clone()).expect("writer");
    writer
        .push(&input, &JoinKeys::new(vec![0]))
        .expect("write input");
    let run = writer.finish().expect("finish run");

    let mut reader = open_reader(&run).expect("open finished run");
    let batch = reader.next().expect("one batch").expect("valid batch");
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(
        batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(),
        &[4, 9, 4]
    );
    let hashes = batch.column(1).as_any().downcast_ref::<arrow::array::UInt64Array>()
        .expect("hash column");
    assert_eq!(&hashes.values()[..], expected_hashes.as_slice());
}

#[test]
fn spill_writer_retains_duplicate_rows_in_input_order() {
    let tracker = tracker();
    let schema = schema();
    let run = source_run(&tracker, &schema, &[3, 3, 1]).expect("write source");
    let mut reader = open_reader(&run).expect("open source");
    let batch = reader.next().expect("batch").expect("decode");
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(
        batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(),
        &[3, 3, 1]
    );
}
