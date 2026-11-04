use common::protocol::{DataSink, DataSource, PhysicalPlan, PhysicalPlanNode, PhysicalPlanOperator};
use common::statistics::OperatorStatisticsSnapshot;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Default)]
pub(super) struct OperatorTotals {
    pub(super) workers: HashSet<u128>,
    pub(super) stage_input_rows: u64,
    pub(super) stage_input_batches: u64,
    pub(super) stage_output_rows: u64,
    pub(super) stage_output_batches: u64,
    pub(super) elapsed_ns: u64,
    pub(super) blocks: u64,
}

struct PlanNode {
    id: u32,
    name: &'static str,
    config: String,
    children: Vec<u32>,
}

pub(super) fn aggregate(samples: &[OperatorStatisticsSnapshot]) -> HashMap<u32, OperatorTotals> {
    let mut totals = HashMap::new();
    for sample in samples {
        let total = totals.entry(sample.identity.node_id).or_insert_with(OperatorTotals::default);
        total.workers.insert(sample.identity.task_id);
        total.stage_input_rows = total.stage_input_rows.saturating_add(metric(sample, "resumable_input_rows"));
        total.stage_input_batches = total.stage_input_batches.saturating_add(metric(sample, "resumable_input_batches"));
        total.stage_output_rows = total.stage_output_rows.saturating_add(sample.output_rows);
        total.stage_output_batches = total.stage_output_batches.saturating_add(sample.output_batches);
        total.elapsed_ns = total.elapsed_ns.saturating_add(sample.elapsed_ns);
        total.blocks = total.blocks.saturating_add(metric(sample, "resumable_blocks"));
    }
    totals
}

pub(super) fn render(
    plan: Option<&PhysicalPlan>,
    samples: &[OperatorStatisticsSnapshot],
    output_materialized_buffer_bytes: u64,
) -> String {
    let totals = aggregate(samples);
    let mut output = format!(
        "VEIN_PROFILE stage row counts sum across phases/workers; worker_ms is summed inclusive operator-step time and may overlap; output_materialized_buffer_bytes={output_materialized_buffer_bytes}\n",
    );
    let Some(plan) = plan else {
        output.push_str("physical plan unavailable\n");
        return output;
    };
    let mut nodes = Vec::new();
    collect_nodes(&plan.root, &mut HashMap::new(), &mut nodes);
    for node in nodes {
        let total = totals.get(&node.id);
        output.push_str(&format!(
            "#{} {} {} children={:?} workers={} stage_in_rows={} stage_in_batches={} stage_out_rows={} stage_out_batches={} worker_ms={:.3} blocks={}\n",
            node.id,
            node.name,
            node.config,
            node.children,
            total.map_or(0, |item| item.workers.len()),
            total.map_or(0, |item| item.stage_input_rows),
            total.map_or(0, |item| item.stage_input_batches),
            total.map_or(0, |item| item.stage_output_rows),
            total.map_or(0, |item| item.stage_output_batches),
            total.map_or(0.0, |item| item.elapsed_ns as f64 / 1_000_000.0),
            total.map_or(0, |item| item.blocks),
        ));
    }
    output
}

fn collect_nodes(
    node: &Arc<PhysicalPlanNode>,
    ids: &mut HashMap<usize, u32>,
    nodes: &mut Vec<PlanNode>,
) -> u32 {
    let pointer = Arc::as_ptr(node) as usize;
    if let Some(id) = ids.get(&pointer) { return *id; }
    let slot = nodes.len();
    let id = u32::try_from(slot).unwrap_or(u32::MAX);
    ids.insert(pointer, id);
    nodes.push(PlanNode {
        id,
        name: node.operator.data_flow().operator,
        config: config(&node.operator),
        children: Vec::new(),
    });
    let children = node.operator.inputs().map(|child| collect_nodes(child, ids, nodes)).collect();
    nodes[slot].children = children;
    id
}

fn metric(sample: &OperatorStatisticsSnapshot, name: &str) -> u64 {
    sample.metrics.get(name).copied().unwrap_or_default()
}

fn config(operator: &PhysicalPlanOperator) -> String {
    match operator {
        PhysicalPlanOperator::Pipeline { source, program, .. } => format!(
            "source={}, expressions={}", source_name(source), program.steps.len()),
        PhysicalPlanOperator::Transform { program, .. } => format!("expressions={}", program.steps.len()),
        PhysicalPlanOperator::Join { plan, .. } => format!(
            "join={:?}, probe_keys={}, build_keys={}", plan.join_type, plan.probe_keys.len(), plan.build_keys.len()),
        PhysicalPlanOperator::Aggregate { plan, .. } | PhysicalPlanOperator::Distinct { plan, .. } => format!(
            "groups={}, aggregates={}", plan.groups, plan.aggs.len()),
        PhysicalPlanOperator::Sort { plan, .. } => match plan.limit {
            Some(limit) => format!(
                "keys={}, top_n_offset={}, top_n_count={}",
                plan.keys.len(), limit.offset, limit.count
            ),
            None => format!("keys={}", plan.keys.len()),
        },
        PhysicalPlanOperator::Limit { spec, .. } => format!("offset={}, count={}", spec.offset, spec.count),
        PhysicalPlanOperator::Sink { sink, .. } => format!("sink={}", match sink.as_ref() {
            DataSink::Client { .. } => "client",
            DataSink::Storage(_) => "storage",
            DataSink::Discard => "discard",
        }),
        PhysicalPlanOperator::Extension { descriptor, .. } => format!("factory={}", descriptor.factory_id),
    }
}

fn source_name(source: &DataSource) -> &'static str {
    match source {
        DataSource::File(_) => "file",
        DataSource::Stream(_) => "stream",
        DataSource::Memory => "memory",
        DataSource::Intermediate(_) => "intermediate",
    }
}
