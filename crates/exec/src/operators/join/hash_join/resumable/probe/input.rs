use crate::operators::join::hash_table::HashTable;
use crate::operators::join::hash_table::probe::{HashProbe, JoinMatch};
use crate::operators::join::rows::JoinType;
use crate::pipeline::DataChunkView;
use common::Result;
use std::sync::Arc;

pub(super) struct ProbeBatch {
    pub(super) view: Arc<DataChunkView>,
    pub(super) cursor: HashProbe<Arc<HashTable>, Arc<DataChunkView>>,
    pub(super) candidates: Vec<JoinMatch>,
    pub(super) candidate_limit: usize,
    pub(super) probe_finished: bool,
    pub(super) unmatched_position: usize,
}

impl ProbeBatch {
    pub(super) fn new(table: Arc<HashTable>, view: DataChunkView, join_type: JoinType) -> Result<Self> {
        let view = Arc::new(view);
        let existence = matches!(join_type, JoinType::Semi | JoinType::Anti | JoinType::NullAwareAnti);
        let mut cursor = HashProbe::new(Arc::clone(&table), Arc::clone(&view), existence)?;
        let mut candidates = Vec::new();
        let candidate_limit = cursor.reserve_candidates_up_to(&mut candidates, super::WORK_QUANTUM)?;
        Ok(Self { view, cursor, candidates, candidate_limit, probe_finished: false, unmatched_position: 0 })
    }
}
