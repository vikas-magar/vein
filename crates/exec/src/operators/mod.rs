//! Physical pipeline stage operators (Sources, Transforms, Sinks).
//!
//! Organizes execution stages by streaming role:
//! - [`source`]: Generates data chunks ([`ScanSource`](source::ScanSource), [`MemorySource`](source::MemorySource)).
//! - [`transform`]: Applies streaming row-window and ordering operators.
//! - [`sink`]: Finalizes storage writes and discarded output; client output uses the bounded result pipeline.

/// Aggregate operators that consume their whole input before emitting
pub mod aggregate;
/// Join operators that consume a second input before emitting
pub mod join;
/// Sink operators that consume data batches
pub mod sink;
/// Source operators that generate data batches
pub mod source;
/// Transform operators that mutate data batches
pub mod transform;

pub use sink::DiscardSink;
pub use source::{MemorySource, ScanSource};
#[cfg(test)]
pub use transform::LimitTransform;
