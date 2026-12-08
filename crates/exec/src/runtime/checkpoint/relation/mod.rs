//! Shared reference-backed storage for adaptive checkpoint batches.
use std::sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}};

use crate::memory::QueryMemoryTracker;
use arrow::datatypes::SchemaRef;
use common::{Result, VeinError};

mod append;
pub(super) mod resumable;
mod source;
mod state;

pub use source::IntermediateRelationSource;

use source::CheckpointInput;
use state::CheckpointState;

/// A completed or in-progress intermediate relation shared by stage sources.
#[derive(Clone)]
pub struct IntermediateRelation {
    schema: SchemaRef,
    tracker: QueryMemoryTracker,
    state: Arc<Mutex<CheckpointState>>,
    rows: Arc<AtomicU64>,
}

impl IntermediateRelation {
    /// Creates an empty relation using the query's memory and spill budgets.
    pub fn new(schema: SchemaRef, tracker: QueryMemoryTracker) -> Self {
        Self {
            schema,
            tracker,
            state: Arc::new(Mutex::new(CheckpointState::CollectingMemory(Vec::new()))),
            rows: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Opens a replay cursor after the producer has sealed this relation.
    pub fn source(&self) -> Result<IntermediateRelationSource> {
        let state = self.state.lock()
            .map_err(|_| VeinError::internal("intermediate relation state poisoned"))?;
        let input = match &*state {
            CheckpointState::SealedMemory(batches) => {
                CheckpointInput::memory(Arc::clone(batches))
            }
            CheckpointState::SealedSpill(run) => CheckpointInput::spill(run.clone()),
            CheckpointState::CollectingMemory(_) | CheckpointState::CollectingSpill(_) => {
                return Err(VeinError::internal(
                    "cannot read an intermediate relation before its producer seals it",
                ));
            }
            CheckpointState::Failed => {
                return Err(VeinError::internal(
                    "cannot read an intermediate relation whose producer failed",
                ));
            }
        };
        Ok(IntermediateRelationSource::new(Arc::clone(&self.schema), input))
    }

    /// Number of rows retained after the producer seals this relation.
    pub fn row_count(&self) -> Result<u64> {
        let state = self.state.lock()
            .map_err(|_| VeinError::internal("intermediate relation state poisoned"))?;
        match &*state {
            CheckpointState::SealedMemory(_) | CheckpointState::SealedSpill(_) => {
                Ok(self.rows.load(Ordering::Acquire))
            }
            CheckpointState::CollectingMemory(_) | CheckpointState::CollectingSpill(_) => {
                Err(VeinError::internal(
                    "intermediate relation row count is unavailable before sealing",
                ))
            }
            CheckpointState::Failed => Err(VeinError::internal(
                "intermediate relation producer failed",
            )),
        }
    }

    pub(crate) fn schema_ref(&self) -> &SchemaRef { &self.schema }
    pub(crate) fn memory_tracker(&self) -> &QueryMemoryTracker { &self.tracker }
}
