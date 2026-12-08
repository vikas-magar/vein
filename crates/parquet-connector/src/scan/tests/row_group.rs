use std::sync::Arc;

use super::support::{
    collect_scan, int64_values, scan_config, scan_with_config, write_multi_row_group_parquet,
};

#[tokio::test]
async fn parquet_scan_reads_only_its_assigned_row_group_range() {
    let dir = tempfile::tempdir().expect("temporary data root");
    let path = write_multi_row_group_parquet(dir.path(), "part-0.parquet");
    let mut config = scan_config(dir.path(), &[("part-0.parquet", path)]);
    config.projected = Arc::new(types::VeinSchema::new(vec![Arc::new(
        types::ResolvedColumn::new(
            types::ColumnId(0),
            "id",
            None,
            types::VeinDataType::Int64,
        ),
    )]));
    config.files[0].scan_unit_range = Some(1..2);
    let scan = scan_with_config(config);
    let values = int64_values(collect_scan(&scan).await.expect("scan assigned row-group range"))
        .expect("read Int64 rows");

    assert_eq!(values, vec![2, 3]);
}
