//! Process-level checks for result and diagnostic stream isolation.

mod support;
mod connection_examples;

use std::path::Path;
use std::process::{Command, Output, Stdio};

#[test]
fn jsonl_results_complete_with_worker_logs_on_stderr() {
    for format in ["pretty", "json"] {
        let root = support::scan_fixture();
        let child = Command::new(env!("CARGO_BIN_EXE_cli"))
            .arg("FROM events |> WHERE id > 0 |> SELECT id |> ORDER id")
            .env("VEIN_DATA_DIR", root.path())
            .env("VEIN_OUTPUT_FORMAT", "jsonl")
            .env("VEIN_LOG_FORMAT", format)
            .env("VEIN_LOG_ANSI", "false")
            .env("RUST_LOG", "warn,vein.audit=info")
            .env_remove("VEIN_AUDIT_LOG_PATH")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("launch CLI");
        let output = support::finish_with_timeout(child);
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 diagnostics");
        assert!(output.status.success(), "{format}: {stderr}");
        assert!(stderr.contains("logging_initialized"), "{stderr}");
        assert!(stderr.contains("parquet_io_backend_selected"), "{stderr}");
        assert!(stderr.contains("tokio-rt-worker"), "{stderr}");
        assert!(stderr.contains("query_finished"), "{stderr}");
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 results");
        let lines = stdout.lines().map(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .unwrap_or_else(|error| panic!("invalid JSONL: {error}: {line}"))
        }).collect::<Vec<_>>();
        assert_eq!(lines.len(), 4, "{stdout}");
        assert_eq!(lines[0]["kind"], "schema");
        for (line, id) in lines[1..].iter().zip(1..=3) {
            assert_eq!(line["vein_col_0"], id);
        }
    }
}

#[test]
fn sql_script_manages_a_connection_and_queries_its_files() {
    let root = support::scan_fixture();
    let path = root.path().to_string_lossy().replace(char::from(92), "/");
    let uri = if path.starts_with('/') {
        format!("file://{path}")
    } else {
        format!("file:///{path}")
    };
    let script = root.path().join("script.vein");
    std::fs::write(&script, format!(
        "CREATE CONNECTION warehouse TO '{uri}';
         SHOW CONNECTIONS;
         FROM files(@warehouse('events/')) |> SELECT path;
         DESCRIBE @warehouse('events/') WITH (format = 'parquet');
         FROM @warehouse('events/') WITH (format = 'parquet') |> WHERE id > 1 |> ORDER id;
         DROP CONNECTION warehouse;
         SHOW CONNECTIONS;"
    )).expect("write script");

    let child = Command::new(env!("CARGO_BIN_EXE_cli"))
        .arg("--query-file").arg(script)
        .env("VEIN_DATA_DIR", root.path())
        .env("VEIN_OUTPUT_FORMAT", "jsonl")
        .env_remove("VEIN_S3_CONNECTIONS")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch CLI");
    let output = support::finish_with_timeout(child);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let diagnostic = &stderr[stderr.floor_char_boundary(stderr.len().saturating_sub(4_000))..];
    assert!(output.status.success(), "{diagnostic}");
    let values: Vec<serde_json::Value> = String::from_utf8_lossy(&output.stdout).lines()
        .map(|line| serde_json::from_str(line).expect("JSON result line"))
        .collect();
    let reported: Vec<_> = values.iter().filter_map(|row| row.get("vein_col_0").cloned()).collect();
    assert_eq!(reported, [
        serde_json::json!("warehouse"), serde_json::json!("warehouse"),
        serde_json::json!("events/part.parquet"), serde_json::json!("id"),
        serde_json::json!(2), serde_json::json!(3), serde_json::json!("warehouse"),
    ]);
}

fn file_uri(path: &Path) -> String {
    let path = path.to_string_lossy().replace(char::from(92), "/");
    if path.starts_with('/') { format!("file://{path}") } else { format!("file:///{path}") }
}

fn run_connection_script(script: &str, data_root: &Path) -> Output {
    let script_path = data_root.join("connection-cases.vein");
    std::fs::write(&script_path, script).expect("write connection script");
    let child = Command::new(env!("CARGO_BIN_EXE_cli"))
        .arg("--query-file").arg(script_path)
        .env("VEIN_DATA_DIR", data_root)
        .env("VEIN_OUTPUT_FORMAT", "jsonl")
        .env_remove("VEIN_S3_CONNECTIONS")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch CLI");
    support::finish_with_timeout(child)
}

#[test]
fn sql_connections_replace_roots_and_scan_single_objects() {
    let first = support::scan_fixture();
    let second = support::scan_fixture_with_ids(&[7, 8]);
    let script = format!(
        "CREATE CONNECTION warehouse TO '{}';\n\
         CREATE CONNECTION archive TO '{}';\n\
         SHOW CONNECTIONS;\n\
         FROM @warehouse('events/') |> SELECT id |> ORDER id;\n\
         FROM @warehouse('events/part.parquet') |> SELECT id |> ORDER id;\n\
         CREATE OR REPLACE CONNECTION warehouse TO '{}';\n\
         FROM @warehouse('events/part.parquet') |> SELECT id |> ORDER id;\n\
         DROP CONNECTION warehouse;\n\
         SHOW CONNECTIONS;\n\
         DROP CONNECTION archive;\n\
         SHOW CONNECTIONS;",
        file_uri(first.path()), file_uri(second.path()), file_uri(second.path()),
    );
    let output = run_connection_script(&script, first.path());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let rows: Vec<serde_json::Value> = String::from_utf8_lossy(&output.stdout).lines()
        .map(|line| serde_json::from_str(line).expect("JSON result line"))
        .collect();
    let values = rows.iter().filter_map(|row| row.get("vein_col_0")).collect::<Vec<_>>();
    let numbers = values.iter().filter_map(|value| value.as_i64()).collect::<Vec<_>>();
    assert_eq!(numbers, [1, 2, 3, 1, 2, 3, 7, 8]);
    let names = values.iter().filter_map(|value| value.as_str()).collect::<Vec<_>>();
    assert!(names.contains(&"warehouse"));
    assert!(names.contains(&"archive"));
}

#[test]
fn sql_connection_errors_cover_duplicate_drop_and_failed_replace() {
    let root = support::scan_fixture();
    let uri = file_uri(root.path());
    let duplicate = run_connection_script(&format!(
        "CREATE CONNECTION warehouse TO '{uri}'; CREATE CONNECTION warehouse TO '{uri}';"
    ), root.path());
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("already exists"));

    let unknown_drop = run_connection_script("DROP CONNECTION missing;", root.path());
    assert!(!unknown_drop.status.success());
    assert!(String::from_utf8_lossy(&unknown_drop.stderr).contains("was not found"));

    let failed_replace = run_connection_script(&format!(
        "CREATE CONNECTION warehouse TO '{uri}';\n\
         CREATE OR REPLACE CONNECTION warehouse TO 's3://bucket/root' WITH (anonymous = 'invalid');"
    ), root.path());
    assert!(!failed_replace.status.success());
    assert!(String::from_utf8_lossy(&failed_replace.stderr).contains("S3 anonymous option must be true or false"));
}

#[test]
fn cli_secret_env_resolves_connection_option_without_printing_value() {
    let root = support::scan_fixture();
    let script = root.path().join("secret-connection.vein");
    std::fs::write(
        &script,
        "CREATE CONNECTION managed TO 's3://bucket/root' WITH (endpoint = SECRET('endpoint'), region = 'us-east-1', anonymous = false);\n\
         SHOW CONNECTIONS;\n\
         DROP CONNECTION managed;",
    )
    .expect("write secret connection script");
    let marker = "https://secret-value-must-not-appear.example.invalid";
    let output = support::finish_with_timeout(
        Command::new(env!("CARGO_BIN_EXE_cli"))
            .arg("--secret-env")
            .arg("endpoint=VEIN_TEST_S3_ENDPOINT")
            .arg("--query-file")
            .arg(script)
            .env("VEIN_TEST_S3_ENDPOINT", marker)
            .env("VEIN_DATA_DIR", root.path())
            .env("VEIN_OUTPUT_FORMAT", "jsonl")
            .env_remove("VEIN_S3_CONNECTIONS")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("launch CLI with endpoint secret"),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(stdout.contains("managed"), "SHOW should expose the connection name: {stdout}");
    assert!(!stdout.contains(marker), "secret value leaked to stdout: {stdout}");
    assert!(!stderr.contains(marker), "secret value leaked to stderr: {stderr}");
}
