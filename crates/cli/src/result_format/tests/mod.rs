use super::OutputFormat;

#[test]
fn timing_mode_drains_without_rows_and_emits_machine_metrics() {
    let format = OutputFormat::Timing;
    assert!(format.is_timing_only());
    assert!(!format.is_json_lines());
    assert!(format.emits_timing());
}

#[test]
fn result_formats_keep_their_row_and_timing_contracts() {
    assert!(OutputFormat::JsonLines.is_json_lines());
    assert!(OutputFormat::JsonLines.emits_timing());
    assert!(!OutputFormat::Pretty.emits_timing());
    assert!(!OutputFormat::Pretty.is_timing_only());
}
