use super::{QueryProgress, QueryStatus};
use common::identifiers::{QueryId, RequestId};
use common::VeinError;
use exec::operators::sink::WriteReceipt;
use exec::runtime::QueryExecutionResources;
use std::sync::Arc;

/// Cloneable observation/cancellation access; never owns or advances the cursor.
///
/// Dropping a control does not cancel execution. The owning handle can outlive
/// its engine/session because its execution and resource owners are retained.
#[derive(Clone)]
pub struct QueryControl {
    pub(super) resources: Arc<QueryExecutionResources>,
}
impl QueryControl {
    /// Stable query identity.
    pub fn query_id(&self) -> QueryId { self.resources.query_id() }
    /// Stable request identity.
    pub fn request_id(&self) -> RequestId { self.resources.request_id() }
    /// Current lifecycle, preserving completed/failed outcomes after cleanup.
    pub fn status(&self) -> QueryStatus { self.resources.query_status() }
    /// Bounded observed counters; no fabricated completion percentage.
    pub fn progress(&self) -> QueryProgress { self.resources.query_progress() }
    /// Records time spent converting a result view into client wire bytes.
    pub fn record_encoding_ns(&self, elapsed_ns: u64) {
        self.resources.telemetry().record_encoding(elapsed_ns);
    }
    /// Records Arrow buffers gathered while preparing a client result packet.
    pub fn record_output_materialized_buffer_bytes(&self, bytes: usize) {
        self.resources.telemetry().record_output_materialized_buffer_bytes(bytes);
    }
    /// Records time spent handing encoded bytes to the client transport.
    pub fn record_transport_ns(&self, elapsed_ns: u64) {
        self.resources.telemetry().record_transport(elapsed_ns);
    }
    /// Requests cooperative cancellation and wakes a pending fetch.
    pub fn cancel(&self) { self.resources.cancel(); }
    /// Retains the original categorized error and its typed source chain.
    pub fn failure(&self) -> Option<Arc<VeinError>> { self.resources.query_failure() }
    /// A confirmed commit receipt, never a prediction of write success.
    pub fn write_receipt(&self) -> Option<Arc<WriteReceipt>> { self.resources.write_receipt() }
}
