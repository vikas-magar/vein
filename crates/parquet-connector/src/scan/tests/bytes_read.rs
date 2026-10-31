use super::*;
use exec::pipeline::Source;
use futures::StreamExt;

/// [`Source::bytes_read`] feeds the runtime's task metrics, so a scan that read
/// storage must never report zero, and reading an extra file must report more
/// bytes than reading one.
#[tokio::test]
async fn scan_reports_bytes_read_from_storage() {
    let dir = tempfile::tempdir().expect("temporary data root");
    let small = write_parquet(dir.path(), "part-0.parquet", 1_024);
    let large = write_parquet(dir.path(), "part-1.parquet", 8_192);

    let one = scan_over(dir.path(), &[("part-0.parquet", small.clone())]);
    let mut cursor = one.cursor();
    while let Some(batch) = cursor.next().await { batch.expect("scan one file"); }
    drop(cursor);
    let one_bytes = one.bytes_read();
    assert!(
        one_bytes > 0,
        "a completed scan must report the bytes it read, not the default zero"
    );

    let both = scan_over(
        dir.path(),
        &[("part-0.parquet", small), ("part-1.parquet", large)],
    );
    let mut cursor = both.cursor();
    while let Some(batch) = cursor.next().await { batch.expect("scan two files"); }
    drop(cursor);
    let both_bytes = both.bytes_read();
    assert!(
        both_bytes > one_bytes,
        "bytes read must accumulate across files: {both_bytes} <= {one_bytes}"
    );
}
