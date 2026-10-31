//! Terminal pipeline sink operators.

/// Discard sink that drops all data
pub mod discard;
/// Incremental storage sink backed by an injected transactional writer.
pub mod storage;
/// Resumable adapters shared by terminal sink implementations.
pub mod resumable;

pub use discard::DiscardSink;
pub use storage::{WriteReceipt, WriteSink, WriteStorage, WriteTransaction};
pub use resumable::{ResumableSinkKernel, SinkCompletion, SinkPipelineState};
