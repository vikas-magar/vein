use common::protocol::{LimitSpec, PhysicalPlanNode, PhysicalPlanOperator};
use std::sync::Arc;

/// Folds a directly adjacent row window into an ordering as a physical Top-N.
///
/// The caller invokes this only for Limit(Sort(input)); other boundaries
/// retain their original order and semantics.
pub(super) fn fuse_limit_into_sort(
    child: &Arc<PhysicalPlanNode>,
    limit: LimitSpec,
) -> Option<Arc<PhysicalPlanNode>> {
    let PhysicalPlanOperator::Sort {
        input,
        plan,
        key_program,
        output_columns,
    } = &child.operator
    else {
        return None;
    };
    if plan.limit.is_some() {
        return None;
    }
    let mut plan = plan.clone();
    plan.limit = Some(limit);
    Some(Arc::new(PhysicalPlanNode {
        output_schema: Arc::clone(&child.output_schema),
        operator: PhysicalPlanOperator::Sort {
            input: Arc::clone(input),
            plan,
            key_program: key_program.clone(),
            output_columns: *output_columns,
        },
    }))
}
