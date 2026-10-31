//! Deterministic physical-plan explanations for the resumable executor.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use common::protocol::{DataSink, PhysicalPlanNode, PhysicalPlanOperator};

#[derive(Debug)]
struct NodeDescriptor {
    node: Arc<PhysicalPlanNode>,
    id: u32,
    operator: &'static str,
    operator_config: String,
    child_ids: OnceLock<Vec<u32>>,
}

/// Stable preorder identifiers and explain details for one canonical plan.
#[derive(Debug)]
pub(crate) struct ExecutionTrace {
    nodes: Vec<Arc<NodeDescriptor>>,
    node_ids: HashMap<usize, u32>,
    query_id: String,
    task_id: String,
}

impl ExecutionTrace {
    pub(crate) fn new(root: &Arc<PhysicalPlanNode>, query_id: String, task_id: String) -> Self {
        let mut trace = Self {
            nodes: Vec::new(),
            node_ids: HashMap::new(),
            query_id,
            task_id,
        };
        trace.visit(root);
        trace
    }

    pub(crate) fn node_id(&self, node: &PhysicalPlanNode) -> u32 {
        self.node_ids
            .get(&(node as *const PhysicalPlanNode as usize))
            .copied()
            .unwrap_or(u32::MAX)
    }
}

mod plan;
mod describe;
use describe::{operator_config, operator_name};

#[cfg(test)]
mod tests;
