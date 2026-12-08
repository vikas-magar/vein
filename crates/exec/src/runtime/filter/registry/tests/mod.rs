use std::sync::Arc;

use arrow::array::BooleanArray;
use common::protocol::extension::OperatorNodeId;
use common::Result;
use types::ColumnId;

use crate::pipeline::DataChunkView;
use super::super::{RuntimeFilter, RuntimeFilterSet};
use super::RuntimeFilterRegistry;

#[derive(Debug)]
struct KeepAll;

impl RuntimeFilter for KeepAll {
    fn name(&self) -> &'static str { "test_keep_all" }
    fn required_columns(&self) -> &[ColumnId] { &[] }
    fn memory_bytes(&self) -> usize { 0 }
    fn evaluate(&self, view: &DataChunkView, _: &[usize]) -> Result<BooleanArray> {
        Ok(BooleanArray::from(vec![true; view.num_rows()]))
    }
}

fn filters() -> Arc<RuntimeFilterSet> {
    Arc::new(RuntimeFilterSet::new(vec![Arc::new(KeepAll)]))
}

#[test]
fn publication_is_bound_to_exact_scan_identity() {
    let registry = RuntimeFilterRegistry::default();
    let scan = OperatorNodeId::new(7);
    let other_scan = OperatorNodeId::new(8);
    let set = filters();

    registry.publish(scan, Arc::clone(&set)).unwrap();

    assert!(Arc::ptr_eq(
        registry.filters_for(scan).unwrap().as_ref().unwrap(),
        &set,
    ));
    assert!(registry.filters_for(other_scan).unwrap().is_none());
}

#[test]
fn publication_is_idempotent_for_the_same_handle_and_rejects_rebuilds() {
    let registry = RuntimeFilterRegistry::default();
    let scan = OperatorNodeId::new(3);
    let set = filters();

    registry.publish(scan, Arc::clone(&set)).unwrap();
    registry.publish(scan, Arc::clone(&set)).unwrap();

    assert!(registry.publish(scan, filters()).is_err());
}
