use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use crate::memory::QueryMemoryTracker;
use crate::operators::join::OutputColumn;
use crate::operators::join::hash_join::BuildResult;
use crate::operators::join::hash_table::{HashTable, JoinKeys};
use crate::pipeline::resumable::{Handoff, InputEvent, LocalStateOperator, OperatorInputPort, OperatorStep, ResumableOperator};
use crate::runtime::join_utils::join_types;
use common::protocol::JoinPlan;
use common::{Result, VeinError};

use super::{JoinProbeStage, spilled::SpilledJoinProbeStage};
use crate::pipeline::resumable::BatchProcessor;

enum ProbeMode {
    Waiting,
    Memory(JoinProbeStage),
    Spilled(SpilledJoinProbeStage),
}

pub(crate) struct JoinProbeCoordinator {
    build_result: Arc<Mutex<Option<BuildResult>>>,
    in_memory_table: Arc<Mutex<Option<Arc<HashTable>>>>,
    plan: JoinPlan,
    tracker: QueryMemoryTracker,
    build_keys: JoinKeys,
    probe_keys: JoinKeys,
    residual_columns: Option<Vec<OutputColumn>>,
    residual: Option<Arc<dyn BatchProcessor>>,
    mode: ProbeMode,
    finished: bool,
}

impl JoinProbeCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        build_result: Arc<Mutex<Option<BuildResult>>>, plan: JoinPlan,
        in_memory_table: Arc<Mutex<Option<Arc<HashTable>>>>,
        tracker: QueryMemoryTracker, build_keys: JoinKeys, probe_keys: JoinKeys,
        residual_columns: Option<Vec<OutputColumn>>, residual: Option<Arc<dyn BatchProcessor>>,
    ) -> Result<Self> {
        Ok(Self {
            build_result,
            in_memory_table,
            plan,
            tracker,
            build_keys,
            probe_keys,
            residual_columns,
            residual,
            mode: ProbeMode::Waiting,
            finished: false,
        })
    }

    fn initialize(&mut self) -> Result<()> {
        if !matches!(self.mode, ProbeMode::Waiting) { return Ok(()); }
        let table = self.in_memory_table.lock()
            .map_err(|_| VeinError::internal("join table publication lock poisoned"))?
            .as_ref().cloned();
        let result = match table {
            Some(table) => BuildResult::InMemory(table),
            None => self.build_result.lock()
                .map_err(|_| VeinError::internal("join build publication lock poisoned"))?
                .take().ok_or_else(|| VeinError::internal("join probe started before build publication"))?,
        };
        self.mode = match result {
            BuildResult::InMemory(table) => {
                let slot = Arc::new(Mutex::new(Some(table)));
                let processor = self.residual.as_ref().map(|value| value.fork()).transpose()?;
                ProbeMode::Memory(JoinProbeStage::new(
                    slot, self.plan.clone(), self.residual_columns.clone(), processor,
                )?)
            }
            BuildResult::Spilled { run, schema, has_null_keys } => ProbeMode::Spilled(
                SpilledJoinProbeStage::new(
                    run, schema, has_null_keys, self.plan.clone(), self.tracker.clone(),
                    self.build_keys.clone(), self.probe_keys.clone(),
                    self.residual_columns.clone(), self.residual.clone(),
                )?,
            ),
        };
        Ok(())
    }

    fn fallback_to_spill(&mut self, error: VeinError) -> Result<OperatorStep<Infallible>> {
        let ProbeMode::Memory(stage) = &mut self.mode else { return Err(error); };
        let Some((table, input)) = stage.take_unstarted_probe()? else { return Err(error); };
        if !self.tracker.is_unlimited() {
            let released = {
                let mut published = self.in_memory_table.lock()
                    .map_err(|_| VeinError::internal("join table publication lock poisoned"))?;
                if published.as_ref().is_some_and(|shared| Arc::ptr_eq(shared, &table)) {
                    published.take()
                } else {
                    None
                }
            };
            drop(released);
        }
        let build_types = join_types(&self.plan.build_types);
        let spilled = SpilledJoinProbeStage::from_table(
            table, &build_types, self.plan.clone(), self.tracker.clone(),
            self.build_keys.clone(), self.probe_keys.clone(),
            self.residual_columns.clone(), self.residual.clone(),
        )?;
        self.mode = ProbeMode::Spilled(spilled);
        self.push_input(OperatorInputPort::new(0), InputEvent::Batch(input))?;
        Ok(OperatorStep::Runnable)
    }
}

impl ResumableOperator for JoinProbeCoordinator {
    type WaitReason = Infallible;

    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>> {
        if port.index() != 0 { return Err(VeinError::invalid_input("join probe accepts input port 0 only")); }
        if self.finished { return Err(VeinError::invalid_input("join probe input is closed")); }
        self.initialize()?;
        match &mut self.mode {
            ProbeMode::Memory(stage) => stage.push_input(port, input),
            ProbeMode::Spilled(stage) => stage.push_input(port, input),
            ProbeMode::Waiting => Err(VeinError::internal("join probe mode did not initialize")),
        }
    }

    fn step(&mut self) -> Result<OperatorStep<Infallible>> {
        if self.finished { return Err(VeinError::internal("join probe coordinator already finished")); }
        let result = match &mut self.mode {
            ProbeMode::Waiting => return Ok(OperatorStep::NeedsInput),
            ProbeMode::Memory(stage) => stage.step(),
            ProbeMode::Spilled(stage) => stage.step(),
        };
        match result {
            Err(error @ VeinError::ResourceExhausted { .. }) => self.fallback_to_spill(error),
            Err(error) => Err(error),
            Ok(step) => {
                self.finished = matches!(step, OperatorStep::Finished);
                Ok(step)
            }
        }
    }
}

impl LocalStateOperator for JoinProbeCoordinator {
    type LocalState = ();

    fn take_local_state(&mut self) -> Result<Self::LocalState> {
        if !self.finished { return Err(VeinError::internal("join probe state requested before completion")); }
        match &mut self.mode {
            ProbeMode::Memory(stage) => stage.take_local_state(),
            ProbeMode::Spilled(stage) => stage.take_local_state(),
            ProbeMode::Waiting => Err(VeinError::internal("join probe finished without a build state")),
        }
    }
}
