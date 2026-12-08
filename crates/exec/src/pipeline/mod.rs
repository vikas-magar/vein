//! Core streaming pipeline primitives and abstractions.
//!
//! Provides the reference-backed [`DataChunkView`] container and resumable
//! execution contracts. Legacy push adapters are compiled only for unit tests.

pub mod node;
pub mod delivery;
pub mod arrow_adapter;
pub mod resumable;
pub mod view;

pub use node::Source;
#[cfg(test)]
pub use node::{PipelineNode, Transform};
pub use view::{DataChunkView, MaterializationReport, RowMapping, SourceRow, ViewColumn, ViewColumnRef, ViewInputRows};

#[cfg(test)]
pub(crate) mod test_support;
