use super::prefer_query_failure;
use common::VeinError;
use std::sync::Arc;

#[test]
fn preserves_operator_failure_over_result_drain_cancellation() {
    let root = Arc::new(VeinError::internal("aggregate kernel failed"));

    let error = prefer_query_failure(VeinError::cancelled(), Some(root));

    assert!(!matches!(error, VeinError::Cancelled));
    assert!(error.to_string().contains("aggregate kernel failed"));
}

#[test]
fn uses_delivery_error_when_query_scope_has_no_failure() {
    let error = prefer_query_failure(VeinError::cancelled(), None);

    assert!(matches!(error, VeinError::Cancelled));
}

#[test]
fn preserves_delivery_error_over_cleanup_cancellation() {
    let error = prefer_query_failure(
        VeinError::internal("client result channel closed"),
        Some(Arc::new(VeinError::cancelled())),
    );

    assert!(error.to_string().contains("client result channel closed"));
}
