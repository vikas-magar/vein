use super::*;
#[test]
fn empty_batch_is_not_eof_and_errors_are_not_replayed() {
    let cursor = Box::pin(futures::stream::iter([
        Ok(dense_view(vec![Arc::new(Int64Array::from(Vec::<i64>::new()))])),
        Ok(view()), Err(common::VeinError::invalid_input("scan failed")),
    ]));
    let mut stage = ScanStage::new(cursor, CancellationToken::new());
    let OperatorStep::Output(empty) = stage.step().unwrap() else { panic!("empty output") };
    assert_eq!(empty.num_rows(), 0);
    assert!(matches!(stage.step().unwrap(), OperatorStep::Output(_)));
    assert!(stage.step().err().unwrap().to_string().contains("scan failed"));
    assert!(stage.step().is_err());
}
