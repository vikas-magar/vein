//! Runtime filter contracts, scan bindings, and join-side filter wiring.
//!
//! Filters are built from execution-local evidence, then bound to source schema
//! positions by an adapter. Payload arrays remain borrowed; only masks are made.

mod contract;
mod policy;
mod set;
mod join_runtime_filter_context;
mod registry;
mod planner;
pub(in crate::runtime) mod lineage;

pub(crate) use registry::RuntimeFilterRegistry;
pub(crate) use planner::JoinRuntimeFilterPlanner;
pub use contract::{RuntimeFilter, RuntimeFilterBuildInput, RuntimeFilterFactory};
pub use policy::{
    ConservativeRuntimeFilterPolicy, RuntimeFilterDecisionContext, RuntimeFilterDecisionPolicy,
    RuntimeFilterPruningDiagnostic,
};
pub use set::{RuntimeFilterBinding, RuntimeFilterSet};

#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use common::Result;
#[cfg(test)]
use arrow::array::BooleanArray;
#[cfg(test)]
use types::ColumnId;

#[cfg(test)]
mod tests;
