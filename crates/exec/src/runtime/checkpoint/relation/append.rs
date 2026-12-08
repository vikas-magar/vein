use std::sync::{Arc, atomic::Ordering};
use common::{Result, VeinError};
use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use crate::pipeline::view::ViewMemoryLease;
use crate::spill::{IpcRunWriter, SpillWriteHandle};
use super::IntermediateRelation;
use super::state::{CheckpointState, SpillingCheckpoint};

impl IntermediateRelation {
pub(super) fn append(&self, mut view: DataChunkView) -> Result<()> {
    view.validate_schema(&self.schema)?;
    let mut state = self
        .state
        .lock()
        .map_err(|_| VeinError::internal("intermediate relation state poisoned"))?;

    match &mut *state {
        CheckpointState::CollectingMemory(batches) => {
            match account_retained_arrays(&self.tracker, &mut view) {
                Ok(()) => {
                    self.add_rows(view.num_rows());
                    batches.push(view);
                    Ok(())
                }
                Err(error) if is_memory_limit_error(&error) => {
                    let previous = std::mem::replace(&mut *state, CheckpointState::Failed);
                    let CheckpointState::CollectingMemory(previous) = previous else {
                        unreachable!("state was checked while holding its lock")
                    };
                    match self.begin_spill(previous) {
                        Ok(mut spilling) => {
                            if let Err(error) = self.write_spill_view(&mut spilling.writer, &view) {
                                *state = CheckpointState::Failed;
                                return Err(error);
                            }
                            self.add_rows(view.num_rows());
                            *state = CheckpointState::CollectingSpill(Box::new(spilling));
                            tracing::info!(
                                target: "vein.statistics",
                                event = "intermediate_checkpoint_spilling",
                                reason = "query_memory_limit",
                                memory_used_bytes = self.tracker.used(),
                                memory_limit_bytes = self.tracker.limit(),
                                "intermediate relation switched from shared memory to IPC spill"
                            );
                            Ok(())
                        }
                        Err(error) => {
                            *state = CheckpointState::Failed;
                            Err(error)
                        }
                    }
                }
                Err(error) => Err(error),
            }
        }
        CheckpointState::CollectingSpill(spilling) => {
            if let Err(error) = self.write_spill_view(&mut spilling.writer, &view) {
                *state = CheckpointState::Failed;
                return Err(error);
            }
            self.add_rows(view.num_rows());
            Ok(())
        }
        CheckpointState::SealedMemory(_) | CheckpointState::SealedSpill(_) => Err(
            VeinError::internal("cannot append to a sealed intermediate relation"),
        ),
        CheckpointState::Failed => Err(VeinError::internal(
            "cannot append to a failed intermediate relation",
        )),
    }
}

fn begin_spill(&self, batches: Vec<DataChunkView>) -> Result<SpillingCheckpoint> {
    let mut pending = self.tracker.spill_manager().create_run()?;
    let output = pending.writer()?;
    let mut writer = IpcRunWriter::new(
        output,
        self.schema.as_ref(),
        "create intermediate relation IPC writer",
    )?;
    for batch in batches {
        self.write_spill_view(&mut writer, &batch)?;
    }
    Ok(SpillingCheckpoint { pending, writer })
}

fn add_rows(&self, rows: usize) {
    let rows = u64::try_from(rows).unwrap_or(u64::MAX);
    let _ = self.rows.try_update(
        Ordering::AcqRel,
        Ordering::Acquire,
        |current| Some(current.saturating_add(rows)),
    );
}

fn write_spill_view(
    &self,
    writer: &mut IpcRunWriter<SpillWriteHandle>,
    view: &DataChunkView,
) -> Result<()> {
    let report = writer.write_view(view, "write intermediate relation IPC batch")?;
    tracing::debug!(
        target: "vein.audit",
        event = "intermediate_checkpoint_batch_spilled",
        rows = view.num_rows(),
        columns = view.num_columns(),
        shared_columns = report.shared_columns,
        gathered_columns = report.gathered_columns,
        gathered_output_buffer_bytes = report.gathered_output_buffer_bytes,
        "intermediate relation batch spilled"
    );
    Ok(())
}

pub(super) fn seal(&self) -> Result<()> {
    let mut state = self
        .state
        .lock()
        .map_err(|_| VeinError::internal("intermediate relation state poisoned"))?;
    let previous = std::mem::replace(&mut *state, CheckpointState::Failed);
    *state = match previous {
        CheckpointState::CollectingMemory(batches) => {
            let rows = self.rows.load(Ordering::Acquire);
            tracing::info!(
                target: "vein.statistics",
                event = "intermediate_checkpoint_sealed",
                storage = "shared_memory",
                batches = batches.len(),
                rows,
                query_reserved_memory_bytes = self.tracker.used(),
                query_memory_limit_bytes = self.tracker.limit(),
                "intermediate relation sealed"
            );
            CheckpointState::SealedMemory(Arc::from(batches))
        }
        CheckpointState::CollectingSpill(spilling) => {
            let SpillingCheckpoint { pending, writer } = *spilling;
            let output = writer.finish("finish intermediate relation IPC run")?;
            let run = pending.commit(output)?;
            tracing::info!(
                target: "vein.statistics",
                event = "intermediate_checkpoint_sealed",
                storage = "ipc_spill",
                spill_bytes = run.bytes(),
                "intermediate relation sealed"
            );
            CheckpointState::SealedSpill(run)
        }
        CheckpointState::SealedMemory(batches) => CheckpointState::SealedMemory(batches),
        CheckpointState::SealedSpill(run) => CheckpointState::SealedSpill(run),
        CheckpointState::Failed => {
            return Err(VeinError::internal("intermediate relation producer failed"));
        }
    };
    Ok(())
}
}

fn account_retained_arrays(tracker: &QueryMemoryTracker, view: &mut DataChunkView) -> Result<()> {
    let tracker_id = tracker.identity();
    view.account_source_arrays(tracker_id, |identity, bytes| {
        let reservation = tracker.lease_retained_array(
            identity,
            bytes,
            "intermediate relation retained arrays",
        )?;
        let lease: std::sync::Arc<dyn ViewMemoryLease> = reservation;
        Ok(lease)
    })
}

fn is_memory_limit_error(error: &VeinError) -> bool {
    matches!(error, VeinError::ResourceExhausted { resource, .. }
        if resource == "intermediate relation retained arrays")
}
