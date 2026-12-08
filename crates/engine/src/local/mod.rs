//! Single-node query orchestration with explicit provider composition.

mod builder;
mod components;
mod connection;
mod file_listing;
mod engine;
mod inspection;
mod prepare;
mod query;
mod stream;
mod tasks;
mod adaptive;
pub use adaptive::{AdaptiveBoundary, AdaptiveCheckpointPolicy, CheckpointCostModel,
    CheckpointWork, CostedCheckpointPolicy, InputDominanceCost, StatisticsCheckpointPolicy};
pub use builder::LocalEngineBuilder;
pub use components::LocalEngineComponents;
pub use engine::LocalQueryEngine;
pub use file_listing::FileListingScanProvider;
pub use prepare::PreparedStatement;
pub use query::{query_statistics_context, LocalQuery, LocalResultStream};

#[cfg(test)]
mod tests;
