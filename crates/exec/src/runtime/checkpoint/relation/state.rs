use std::sync::Arc;
use crate::pipeline::DataChunkView;
use crate::spill::{IpcRunWriter, PendingSpillRun, SpillRun, SpillWriteHandle};

pub(super) enum CheckpointState {
    CollectingMemory(Vec<DataChunkView>),
    CollectingSpill(Box<SpillingCheckpoint>),
    SealedMemory(Arc<[DataChunkView]>),
    SealedSpill(SpillRun),
    Failed,
}

pub(super) struct SpillingCheckpoint {
    pub(super) pending: PendingSpillRun,
    pub(super) writer: IpcRunWriter<SpillWriteHandle>,
}
