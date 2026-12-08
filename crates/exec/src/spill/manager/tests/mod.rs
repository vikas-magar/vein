use super::*;
use crate::spill::LocalSpillStorage;
use common::cancellation::CancellationToken;
use error::VeinError;
use std::io::Write;
use std::sync::Arc;

fn manager(limit: u64) -> SpillManager {
    SpillManager::with_storage(CancellationToken::new(), limit, Arc::new(LocalSpillStorage::new()))
}

#[test]
fn committed_run_accounts_bytes_until_its_last_handle_drops() {
    let manager = manager(16);
    let mut pending = manager.create_run().expect("create spill run");
    let mut writer = pending.writer().expect("open spill writer");
    writer.write_all(b"spill").expect("write spill bytes");
    let run = pending.commit(writer).expect("commit spill run");
    let retained = run.clone();
    assert_eq!(run.bytes(), 5);
    assert_eq!(manager.disk_used(), 5);
    assert_eq!(manager.disk_peak(), 5);
    assert!(manager.exists(&run));
    drop(run);
    assert_eq!(manager.disk_used(), 5);
    assert!(manager.exists(&retained));
    drop(retained);
    assert_eq!(manager.disk_used(), 0);
}

#[test]
fn disk_quota_failure_releases_partial_run() {
    let manager = manager(4);
    let mut pending = manager.create_run().expect("create spill run");
    let mut writer = pending.writer().expect("open spill writer");
    assert!(writer.write_all(b"12345").is_err());
    let error = pending.commit(writer).expect_err("run over quota must fail");
    assert!(matches!(error, VeinError::ResourceExhausted { requested: 5, limit: 4, .. }));
    assert_eq!(manager.disk_used(), 0);
}

#[test]
fn dropping_uncommitted_run_removes_partial_file_and_releases_accounting() {
    let manager = manager(16);
    let mut pending = manager.create_run().expect("create spill run");
    let directory = manager.local_directory().expect("lazy directory created");
    let mut writer = pending.writer().expect("open spill writer");
    writer.write_all(b"partial").expect("write partial run");
    drop(writer);
    assert_eq!(manager.disk_used(), 7);
    drop(pending);
    assert_eq!(manager.disk_used(), 0);
    assert_eq!(std::fs::read_dir(directory).unwrap().count(), 0);
}
