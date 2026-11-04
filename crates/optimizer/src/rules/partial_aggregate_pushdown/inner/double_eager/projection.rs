//! Restores the original output types and schema after state combination.

use std::sync::Arc;

use plan::{LogicalExpr, LogicalPlan, ResolvedColumnRef, VeinSchema};

pub(super) fn final_projection(
    upper: LogicalPlan,
    group_count: usize,
    schema: &VeinSchema,
    outputs: &[ResolvedColumnRef],
) -> LogicalPlan {
    let mut projection = schema.fields[..group_count].iter().cloned()
        .map(LogicalExpr::Column).collect::<Vec<_>>();
    for (wide, original) in outputs.iter().zip(&schema.fields[group_count..]) {
        let value = LogicalExpr::Column(Arc::clone(wide));
        projection.push(if wide.data_type == original.data_type { value } else {
            LogicalExpr::Cast { expr: Box::new(value), target_type: original.data_type.clone() }
        });
    }
    LogicalPlan::Project { input: Box::new(upper), exprs: projection, schema: Box::new(schema.clone()) }
}
