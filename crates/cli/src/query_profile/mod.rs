mod format;
#[cfg(test)]
mod tests;

use common::protocol::PhysicalPlan;
use common::statistics::QueryStatisticsContext;
use std::sync::Arc;

pub(super) fn enabled() -> bool {
    std::env::var("VEIN_PROFILE").is_ok_and(|value| {
        value == "1" || value.eq_ignore_ascii_case("true")
    })
}

pub(super) struct Capture {
    plan: Option<PhysicalPlan>,
    statistics: Arc<QueryStatisticsContext>,
}

impl Capture {
    pub(super) fn new(
        plan: Option<PhysicalPlan>,
        statistics: Arc<QueryStatisticsContext>,
    ) -> Self {
        Self { plan, statistics }
    }

    pub(super) fn render(&self, output_materialized_buffer_bytes: u64) -> String {
        format::render(
            self.plan.as_ref(),
            &self.statistics.operator_statistics(),
            output_materialized_buffer_bytes,
        )
    }
}
