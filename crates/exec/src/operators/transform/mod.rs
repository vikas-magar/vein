//! Pipeline transform operators.
//!
//! Streaming boundary transforms for row windows and global ordering.

/// Limit transform for row truncation and offset slicing across batches.
pub mod limit;
/// Blocking, global row ordering over the chunks received by one task.
#[path = "sort/mod.rs"]
pub mod sort;

#[cfg(test)]
pub use limit::LimitTransform;
