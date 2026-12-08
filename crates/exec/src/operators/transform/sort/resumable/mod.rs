//! Resumable sort sink and bounded output phases.
mod config;
mod cursor;
mod merge_sort;
mod sink;
mod source;
mod state;
pub(super) mod spill;
mod input;
mod external;

pub use config::SortExecutionConfig;
pub use state::SortPipelineState;

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
