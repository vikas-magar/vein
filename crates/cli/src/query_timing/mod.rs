pub(crate) fn machine_timing_line(
    prepare_us: u64,
    execute_us: u64,
    format_us: u64,
    total_us: u64,
    delivery: DeliverySnapshot,
    tracked_peak_bytes: usize,
    spill_bytes: u64,
    output_materialized_buffer_bytes: u64,
) -> String {
    format!(
        "VEIN_TIMING prepare_us={prepare_us} first_batch_us={} drain_us={} delivery_us={} execute_us={execute_us} format_us={format_us} tracked_peak_bytes={tracked_peak_bytes} spill_bytes={spill_bytes} output_materialized_buffer_bytes={output_materialized_buffer_bytes} total_us={total_us}",
        field(delivery.first_batch_us),
        field(delivery.drain_us),
        delivery.delivery_us,
    )
}

fn field(value: Option<u64>) -> String {
    value.map_or_else(|| "unavailable".to_owned(), |value| value.to_string())
}

#[cfg(test)]
mod tests;
use common::time::Instant;

/// Measures delivery as observed by the client, including consumer processing.
pub(crate) struct DeliveryTiming {
    started: Instant,
    first_batch_us: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DeliverySnapshot {
    pub(crate) first_batch_us: Option<u64>,
    pub(crate) drain_us: Option<u64>,
    pub(crate) delivery_us: u64,
}

impl DeliveryTiming {
    pub(crate) fn new() -> Self {
        Self { started: Instant::now(), first_batch_us: None }
    }

    pub(crate) fn observe_batch(&mut self) {
        if self.first_batch_us.is_none() {
            self.first_batch_us = Some(self.started.elapsed().as_micros() as u64);
        }
    }

    pub(crate) fn finish(self) -> DeliverySnapshot {
        let delivery_us = self.started.elapsed().as_micros() as u64;
        let drain_us = self.first_batch_us.map(|first| delivery_us.saturating_sub(first));
        tracing::info!(target: "vein.audit", event = "query_delivery_timing",
            first_batch_us = ?self.first_batch_us, drain_us = ?drain_us, delivery_us,
            timing_scope = "client_observed_including_consumer_processing",
            "query result delivery timing");
        DeliverySnapshot { first_batch_us: self.first_batch_us, drain_us, delivery_us }
    }
}
