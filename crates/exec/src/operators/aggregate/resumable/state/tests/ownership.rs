use super::*;

#[tokio::test]
async fn local_combination_preserves_source_key_buffers_and_counts() {
    let tracker = QueryMemoryTracker::unlimited(common::cancellation::CancellationToken::new());
    let state = state(Some(1_000_000), tracker);
    let source: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 10]));
    for _ in 0..2 {
        let mut local = worker(&state);
        local.accumulate(DataChunkView::from_dense_arrays(vec![
            Arc::clone(&source), Arc::new(Int64Array::from(vec![1, 1, 1])),
        ]).unwrap()).unwrap();
        assert_eq!(local.group_count(), 2);
        assert!(local.metrics().group_index_capacity < 100);
        state.combine_stage(phase(), Box::new(local)).unwrap();
    }
    let output = state.canonical.lock().unwrap().finish().await.unwrap();
    let mut rows = Vec::new();
    for batch in output {
        for row in 0..batch.num_rows() {
            let (key, key_row) = batch.resolve(0, row).unwrap().unwrap();
            assert_eq!(key.to_data().buffers()[0].as_ptr(), source.to_data().buffers()[0].as_ptr());
            let (count, count_row) = batch.resolve(1, row).unwrap().unwrap();
            rows.push((
                key.as_any().downcast_ref::<Int64Array>().unwrap().value(key_row),
                count.as_any().downcast_ref::<Int64Array>().unwrap().value(count_row),
            ));
        }
    }
    rows.sort_unstable();
    assert_eq!(rows, vec![(10, 4), (20, 2)]);
}
