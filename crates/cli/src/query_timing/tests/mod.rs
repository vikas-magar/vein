use super::{DeliverySnapshot, machine_timing_line};

#[test]
fn machine_timing_line_has_stable_named_phase_fields() {
    assert_eq!(
        machine_timing_line(
            11,
            22,
            3,
            36,
            DeliverySnapshot {
                first_batch_us: Some(12),
                drain_us: Some(5),
                delivery_us: 17,
            },
            128,
            0,
            96,
        ),
        "VEIN_TIMING prepare_us=11 first_batch_us=12 drain_us=5 delivery_us=17 execute_us=22 format_us=3 tracked_peak_bytes=128 spill_bytes=0 output_materialized_buffer_bytes=96 total_us=36"
    );
}
