use common::{Result, VeinError};

use crate::memory::QueryMemoryTracker;
use crate::operators::join::spill::{
    JoinPartitionCursor, JoinSpillExecutionConfig, JoinSpillRun, JoinSpillSchema,
};

pub(super) struct SpillPair {
    pub(super) build: Option<JoinSpillRun>,
    pub(super) probe: Option<JoinSpillRun>,
    pub(super) bit: u32,
}

#[derive(Clone, Copy)]
enum Side { Build, Probe }

pub(super) struct PartitionWork {
    pair: SpillPair,
    build_children: Option<[Option<JoinSpillRun>; 2]>,
    probe_children: Option<[Option<JoinSpillRun>; 2]>,
    side: Side,
    cursor: Option<JoinPartitionCursor>,
}

impl PartitionWork {
    pub(super) fn new(pair: SpillPair) -> Self {
        let build_children = pair.build.is_none().then_some([None, None]);
        let probe_children = pair.probe.is_none().then_some([None, None]);
        Self { pair, build_children, probe_children, side: Side::Build, cursor: None }
    }

    pub(super) fn advance(
        &mut self,
        build_schema: &JoinSpillSchema,
        probe_schema: &JoinSpillSchema,
        tracker: &QueryMemoryTracker,
    ) -> Result<Option<[SpillPair; 2]>> {
        if let Some(cursor) = &mut self.cursor {
            let Some(children) = cursor.step()? else { return Ok(None); };
            match self.side {
                Side::Build => self.build_children = Some(children),
                Side::Probe => self.probe_children = Some(children),
            }
            self.cursor = None;
            return Ok(None);
        }
        if self.build_children.is_none() {
            self.start_side(Side::Build, build_schema, tracker)?;
            return Ok(None);
        }
        if self.probe_children.is_none() {
            self.start_side(Side::Probe, probe_schema, tracker)?;
            return Ok(None);
        }
        let mut build = self.build_children.take().ok_or_else(|| VeinError::internal("join build partitions are missing"))?;
        let mut probe = self.probe_children.take().ok_or_else(|| VeinError::internal("join probe partitions are missing"))?;
        let bit = self.pair.bit.checked_add(1)
            .ok_or_else(|| VeinError::resource_exhausted("join spill partition depth", u128::MAX, u128::from(u64::BITS)))?;
        Ok(Some([
            SpillPair { build: build[0].take(), probe: probe[0].take(), bit },
            SpillPair { build: build[1].take(), probe: probe[1].take(), bit },
        ]))
    }

    fn start_side(
        &mut self,
        side: Side,
        schema: &JoinSpillSchema,
        tracker: &QueryMemoryTracker,
    ) -> Result<()> {
        let run = match side {
            Side::Build => self.pair.build.as_ref(),
            Side::Probe => self.pair.probe.as_ref(),
        }.ok_or_else(|| VeinError::internal("join spill side has no run"))?;
        self.cursor = Some(JoinPartitionCursor::new(
            std::slice::from_ref(run), schema.clone(), tracker.clone(), self.pair.bit,
            JoinSpillExecutionConfig::default(),
        )?);
        self.side = side;
        Ok(())
    }
}
