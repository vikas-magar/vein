//! Client-neutral resumable execution for terminal sinks.

mod builtins;
mod kernel;
mod stage;
mod state;

pub use kernel::{ResumableSinkKernel, SinkCompletion};
pub use state::SinkPipelineState;

#[cfg(test)]
mod tests;
