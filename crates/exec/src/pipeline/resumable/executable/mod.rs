//! Executable pipeline construction over canonical plan-node references.

mod factory;
mod worker;
mod stage;
mod pipeline;
mod properties;
mod builder;
mod validation;

pub use factory::{OperatorPreparationContext, PipelineOperatorProvider, PipelineOperatorState};
pub use worker::WorkerExecutionContext;
pub use stage::ExecutableStage;
pub use pipeline::{ExecutablePipeline, PipelineInstance};
pub use properties::ResolvedPipelineProperties;
pub use builder::ExecutablePipelinePlan;

#[cfg(test)]
mod tests;
