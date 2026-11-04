//! Owned per-input cursor and the resumable probe-stage lifecycle.
mod input;
mod matches;
mod unmatched;
mod coordinator;
mod spilled;

pub(crate) use coordinator::JoinProbeCoordinator;

use super::super::build_matches::BuildMatchSet;
use crate::operators::join::OutputColumn;
use crate::operators::join::hash_join::output::JoinOutputComposer;
use crate::operators::join::hash_table::HashTable;
use crate::operators::join::rows::{JoinType, OutputRow};
use crate::pipeline::resumable::{BatchProcessor, Handoff, InputEvent, LocalStateOperator,
                                 OperatorInputPort, OperatorStep, ResumableOperator};
use crate::pipeline::{DataChunkView, ViewColumnRef};
use crate::runtime::join_utils::{join_outputs, join_type, join_types};
use common::protocol::JoinPlan;
use common::{Result, VeinError};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

const WORK_QUANTUM: usize = crate::operators::join::hash_table::probe::control::MAX_WORK_BETWEEN_POLLS;
/// Keeps resumable turns small while emitting downstream-sized join views.
const OUTPUT_BATCH_ROWS: usize = 1024;

pub(super) struct JoinProbeStage {
    table_slot: Arc<Mutex<Option<Arc<HashTable>>>>,
    table: Option<Arc<HashTable>>,
    join_type: JoinType,
    probe_types: Vec<arrow::datatypes::DataType>,
    output: JoinOutputComposer,
    residual_output: Option<JoinOutputComposer>,
    residual_processor: Option<Box<dyn BatchProcessor>>,
    batch: Option<input::ProbeBatch>,
    input: Option<DataChunkView>,
    build_matches: Option<BuildMatchSet>,
    output_rows: Vec<OutputRow>,
    residual_rows: Vec<OutputRow>,
    build_output_position: usize,
    ended: bool,
    finished: bool,
    probe_started: bool,
}

impl JoinProbeStage {
    pub(super) fn new(
        table_slot: Arc<Mutex<Option<Arc<HashTable>>>>,
        plan: JoinPlan,
        residual_columns: Option<Vec<OutputColumn>>,
        residual_processor: Option<Box<dyn BatchProcessor>>,
    ) -> Result<Self> {
        let join_type = join_type(plan.join_type)?;
        let probe_types = join_types(&plan.probe_types);
        let build_types = join_types(&plan.build_types);
        let columns = join_outputs(&plan.outputs);
        let output = JoinOutputComposer::new(&view_columns(&columns), &build_types);
        let residual_output = residual_columns.map(|columns|
            JoinOutputComposer::new(&view_columns(&columns), &build_types));
        if plan.residual.is_some() != residual_processor.is_some()
            || plan.residual.is_some() != residual_output.is_some()
        {
            return Err(VeinError::planning("join residual program, columns and processor must be bound together", None));
        }
        Ok(Self {
            table_slot,
            table: None,
            join_type,
            probe_types,
            output,
            residual_output,
            residual_processor,
            batch: None,
            input: None,
            build_matches: None,
            output_rows: Vec::new(),
            residual_rows: Vec::new(),
            build_output_position: 0,
            ended: false,
            finished: false,
            probe_started: false,
        })
    }

    fn table(&mut self) -> Result<Arc<HashTable>> {
        if let Some(table) = &self.table { return Ok(Arc::clone(table)); }
        let table = self.table_slot.lock().map_err(|_| VeinError::internal("join build publication lock poisoned"))?
            .as_ref().cloned().ok_or_else(|| VeinError::internal("join probe started before build publication"))?;
        if self.join_type.tracks_build_matches() { self.build_matches = Some(BuildMatchSet::new(&table)); }
        self.table = Some(Arc::clone(&table));
        Ok(table)
    }
}

impl ResumableOperator for JoinProbeStage {
    type WaitReason = Infallible;

    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>> {
        if port.index() != 0 { return Err(VeinError::invalid_input("join probe accepts input port 0 only")); }
        if self.ended || self.finished { return Err(VeinError::invalid_input("join probe input is closed")); }
        if self.input.is_some() || self.batch.is_some() { return Ok(Handoff::Retry(input)); }
        match input {
            InputEvent::Batch(batch) => self.input = Some(batch),
            InputEvent::EndOfInput => self.ended = true
        }
        Ok(Handoff::Accepted)
    }

    fn step(&mut self) -> Result<OperatorStep<Self::WaitReason>> {
        if self.finished { return Err(VeinError::internal("join probe stage already finished")); }
        if self.batch.is_some() { return matches::drive(self); }
        if let Some(view) = self.input.take() {
            let table = self.table()?;
            match input::ProbeBatch::new(table, view.clone(), self.join_type) {
                Ok(batch) => {
                    self.probe_started = true;
                    self.batch = Some(batch);
                }
                Err(error) => {
                    self.input = Some(view);
                    return Err(error);
                }
            }
            return Ok(OperatorStep::Runnable);
        }
        if self.ended { return unmatched::finish_build_side(self); }
        Ok(OperatorStep::NeedsInput)
    }
}

impl JoinProbeStage {
    pub(super) fn take_unstarted_probe(&mut self) -> Result<Option<(Arc<HashTable>, DataChunkView)>> {
        if self.probe_started || self.batch.is_some() { return Ok(None); }
        let Some(input) = self.input.take() else { return Ok(None); };
        let Some(table) = self.table.take() else {
            self.input = Some(input);
            return Ok(None);
        };
        self.build_matches = None;
        self.table_slot.lock().map_err(|_| VeinError::internal("join build publication lock poisoned"))?.take();
        Ok(Some((table, input)))
    }
}

impl LocalStateOperator for JoinProbeStage {
    type LocalState = ();
    fn take_local_state(&mut self) -> Result<Self::LocalState> {
        if !self.finished { return Err(VeinError::internal("join probe state requested before completion")); }
        Ok(())
    }
}

fn view_columns(columns: &[OutputColumn]) -> Vec<ViewColumnRef> {
    columns.iter().map(|column| match column {
        OutputColumn::Probe(column) => ViewColumnRef { input: 0, column: *column },
        OutputColumn::Build(column) => ViewColumnRef { input: 1, column: *column },
    }).collect()
}
