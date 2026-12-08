mod drive;
mod input;
mod partition;

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;

use common::protocol::JoinPlan;

use crate::memory::QueryMemoryTracker;
use crate::operators::join::OutputColumn;
use crate::operators::join::hash_table::{HashTable, JoinKeys};
use crate::operators::join::rows::JoinType;
use crate::operators::join::spill::{JoinSpillRun, JoinSpillSchema, JoinSpillWriter};
use crate::pipeline::resumable::{BatchProcessor, OperatorStep};
use crate::runtime::join_utils::join_type;
use common::Result;


pub(crate) struct SpilledJoinProbeStage {
    plan: JoinPlan,
    tracker: QueryMemoryTracker,
    build_keys: JoinKeys,
    probe_keys: JoinKeys,
    build_schema: JoinSpillSchema,
    probe_schema: JoinSpillSchema,
    build_run: Option<JoinSpillRun>,
    writer: Option<JoinSpillWriter>,
    build_has_null_keys: bool,
    null_aware_anti: bool,
    residual: Option<Arc<dyn BatchProcessor>>,
    residual_columns: Option<Vec<OutputColumn>>,
    jobs: VecDeque<partition::SpillPair>,
    partitioning: Option<partition::PartitionWork>,
    loading: Option<drive::BuildLoad>,
    active: Option<drive::ActivePartition>,
    ended: bool,
    finished: bool,
}

impl SpilledJoinProbeStage {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        build_run: JoinSpillRun,
        build_schema: JoinSpillSchema,
        build_has_null_keys: bool,
        plan: JoinPlan,
        tracker: QueryMemoryTracker,
        build_keys: JoinKeys,
        probe_keys: JoinKeys,
        residual_columns: Option<Vec<OutputColumn>>,
        residual: Option<Arc<dyn BatchProcessor>>,
    ) -> Result<Self> {
        let probe_types = crate::runtime::join_utils::join_types(&plan.probe_types);
        let probe_schema = JoinSpillSchema::new(&probe_types);
        let null_aware_anti = join_type(plan.join_type)? == JoinType::NullAwareAnti;
        let writer = if null_aware_anti && build_has_null_keys {
            None
        } else {
            Some(JoinSpillWriter::new(tracker.clone(), probe_schema.clone())?)
        };
        Ok(Self {
            plan,
            tracker,
            build_keys,
            probe_keys,
            build_schema,
            probe_schema,
            build_run: Some(build_run),
            writer,
            build_has_null_keys,
            null_aware_anti,
            residual,
            residual_columns,
            jobs: VecDeque::new(),
            partitioning: None,
            loading: None,
            active: None,
            ended: false,
            finished: false,
        })
    }

    pub(crate) fn from_table(
        table: Arc<HashTable>,
        build_types: &[arrow::datatypes::DataType],
        plan: JoinPlan,
        tracker: QueryMemoryTracker,
        build_keys: JoinKeys,
        probe_keys: JoinKeys,
        residual_columns: Option<Vec<OutputColumn>>,
        residual: Option<Arc<dyn BatchProcessor>>,
    ) -> Result<Self> {
        let schema = JoinSpillSchema::new(build_types);
        let has_null_keys = table.has_null_keys();
        let mut writer = JoinSpillWriter::new(tracker.clone(), schema.clone())?;
        for view in table.build_views() {
            writer.push(view, &build_keys)?;
        }
        let run = writer.finish()?;
        drop(table);
        Self::new(run, schema, has_null_keys, plan, tracker, build_keys, probe_keys,
                  residual_columns, residual)
    }

    pub(crate) fn push_input(
        &mut self,
        port: crate::pipeline::resumable::OperatorInputPort,
        input: crate::pipeline::resumable::InputEvent,
    ) -> Result<crate::pipeline::resumable::Handoff<crate::pipeline::resumable::InputEvent>> {
        input::SpilledJoinProbeStage::accept_input(self, port, input)
    }

    pub(crate) fn step(&mut self) -> Result<OperatorStep<Infallible>> {
        drive::SpilledJoinProbeStage::drive_step(self)
    }

    pub(crate) fn take_local_state(&mut self) -> Result<()> {
        drive::SpilledJoinProbeStage::verify_finished(self)
    }
}
