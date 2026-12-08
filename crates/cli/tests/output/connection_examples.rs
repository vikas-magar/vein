use std::path::Path;
use std::process::{Command, Stdio};

use super::support;

#[test]
fn local_connection_example_runs_with_fixture_roots() {
    let root = support::scan_fixture();
    let replacement = support::scan_fixture_with_ids(&[7, 8]);
    let example_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../assets/sql/examples/connection-local.vein");
    let example = std::fs::read_to_string(example_path).expect("read local connection example");
    let script = example
        .replace("file:///absolute/path/to/parquet-root", &super::file_uri(root.path()))
        .replace("file:///absolute/path/to/archive-root", &super::file_uri(root.path()))
        .replace("file:///absolute/path/to/new-archive-root", &super::file_uri(replacement.path()))
        .replace("events/part-00000.parquet", "events/part.parquet");
    let script_path = root.path().join("connection-local-example.vein");
    std::fs::write(&script_path, script).expect("write adapted local example");

    let output = support::finish_with_timeout(
        Command::new(env!("CARGO_BIN_EXE_cli"))
            .arg("--query-file")
            .arg(script_path)
            .env("VEIN_DATA_DIR", root.path())
            .env("VEIN_OUTPUT_FORMAT", "jsonl")
            .env_remove("VEIN_S3_CONNECTIONS")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("launch CLI"),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let diagnostic = &stderr[stderr.floor_char_boundary(stderr.len().saturating_sub(1_500))..];
    assert!(output.status.success(), "{diagnostic}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("local_data"), "{stdout}");
    assert!(stdout.contains("local_archive"), "{stdout}");
    assert!(stdout.contains("events/part.parquet"), "{stdout}");
    assert!(stdout.contains("7"), "replacement root was not scanned: {stdout}");
}
