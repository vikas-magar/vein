//! Shared join-filter planning for recursive and resumable execution.
use std::sync::Arc;

use common::protocol::DataSource;
use common::Result;
use crate::runtime::filter::{RuntimeFilterDecisionPolicy, RuntimeFilterFactory, RuntimeFilterSet};
use crate::runtime::filter::contract::RuntimeFilterBuildInput;
use crate::runtime::filter::join_runtime_filter_context::JoinRuntimeFilterContext;

mod prepare;
mod build;

pub(crate) use prepare::JoinRuntimeFilterPlanner;
