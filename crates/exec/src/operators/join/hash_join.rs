//! Hash-join build state and resumable build/probe stages.
//!
//! A join is a pipeline breaker: the resumable build phase publishes its
//! completed table before the resumable probe phase begins. [`BuildSink`]
//! retains the shared hash-table and spill implementation used by both phases.

mod build;
mod build_matches;
pub(crate) mod output;
pub(crate) mod resumable;

pub use build::BuildSink;
pub(crate) use build::BuildResult;
