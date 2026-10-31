use super::*;
use arrow::array::{ArrayRef, Int64Array};
use futures::StreamExt;
use std::sync::Arc;

#[tokio::test]
async fn cursor_transfers_the_view_once_then_reports_eof() {
    let values = Arc::new(Int64Array::from(vec![4, 8])) as ArrayRef;
    let view = DataChunkView::from_dense_arrays(vec![values]).expect("view");
    let mut cursor = Box::new(MemorySource::new(view))
        .into_cursor()
        .expect("memory source cursor");

    let output = cursor.next().await.expect("one view").expect("view result");
    assert_eq!(output.num_rows(), 2);
    assert!(cursor.next().await.is_none());
}
