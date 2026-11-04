use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use crate::operators::join::hash_join::BuildSink;
use crate::operators::join::spill::{open_reader, payload_view};
use crate::pipeline::resumable::{Handoff, InputEvent, LocalStateOperator, OperatorInputPort, OperatorStep, ResumableOperator};
use crate::spill::SpillStream;
use arrow::ipc::reader::FileReader;
use common::{Result, VeinError};

use super::super::JoinProbeStage;
pub(super) use super::SpilledJoinProbeStage;
use super::partition::{PartitionWork, SpillPair};

pub(super) struct BuildLoad {
    pair: SpillPair,
    reader: Option<FileReader<Box<dyn SpillStream>>>,
    sink: BuildSink,
    _probe_headroom: crate::memory::MemoryReservation,
}

pub(super) struct ActivePartition {
    _pair: SpillPair,
    probe: JoinProbeStage,
    reader: Option<FileReader<Box<dyn SpillStream>>>,
    input_ended: bool,
}

impl SpilledJoinProbeStage {
    pub(super) fn drive_step(&mut self) -> Result<OperatorStep<Infallible>> {
        if self.finished { return Err(VeinError::internal("spilled join probe already finished")); }
        self.tracker.check_cancelled()?;
        if !self.ended { return Ok(OperatorStep::NeedsInput); }
        if self.null_aware_anti && self.build_has_null_keys {
            self.finished = true;
            return Ok(OperatorStep::Finished);
        }
        if self.active.is_some() { return self.step_active(); }
        if self.loading.is_some() { return self.step_build_load(); }
        if self.partitioning.is_some() { return self.step_partition(); }
        if let Some(pair) = self.jobs.pop_front() {
            return self.start_pair(pair);
        }
        self.finished = true;
        Ok(OperatorStep::Finished)
    }

    fn start_pair(&mut self, pair: SpillPair) -> Result<OperatorStep<Infallible>> {
        // Building cannot consume the probe/output working set. Holding credit
        // during loading makes an oversized partition repartition early.
        let available = self.tracker.limit().saturating_sub(self.tracker.used());
        let headroom_bytes = if self.tracker.is_unlimited() { 0 } else { available / 2 };
        let probe_headroom = self.tracker.reserve(headroom_bytes, "join probe headroom")?;
        let sink = match BuildSink::with_memory_tracker(
            self.probe_keys.clone(), self.build_keys.clone(), self.tracker.clone(),
        ) {
            Ok(sink) => sink,
            Err(error @ VeinError::ResourceExhausted { .. }) => {
                self.partitioning = Some(PartitionWork::new(pair));
                let _ = error;
                return Ok(OperatorStep::Runnable);
            }
            Err(error) => return Err(error),
        };
        let reader = pair.build.as_ref().map(open_reader).transpose()?;
        self.loading = Some(BuildLoad { pair, reader, sink, _probe_headroom: probe_headroom });
        Ok(OperatorStep::Runnable)
    }

    fn step_build_load(&mut self) -> Result<OperatorStep<Infallible>> {
        let mut load = self.loading.take().ok_or_else(|| VeinError::internal("join build load disappeared"))?;
        let next = load.reader.as_mut().and_then(Iterator::next);
        if let Some(batch) = next {
            let decoded = crate::pipeline::arrow_adapter::from_record_batch(batch.map_err(|error| {
                VeinError::internal(format!("decode join build run: {error}"))
            })?)?;
            let view = match payload_view(
                decoded, &self.build_schema, &self.tracker,
            ) {
                Ok(view) => view,
                Err(VeinError::ResourceExhausted { .. }) => {
                    // The decoded payload is larger than the remaining budget.
                    // Restart from the intact run with smaller hash partitions;
                    // dropping this load releases its partial table and headroom.
                    self.partitioning = Some(PartitionWork::new(load.pair));
                    return Ok(OperatorStep::Runnable);
                }
                Err(error) => return Err(error),
            };
            match load.sink.accumulate(view) {
                Ok(()) => {}
                Err(VeinError::ResourceExhausted { .. }) => {
                    self.partitioning = Some(PartitionWork::new(load.pair));
                    return Ok(OperatorStep::Runnable);
                }
                Err(error) => return Err(error),
            }
            self.loading = Some(load);
            return Ok(OperatorStep::Runnable);
        }
        load.reader = None;
        load.sink.complete()?;
        let table = Arc::new(load.sink.finish());
        load.pair.build = None;
        let slot = Arc::new(Mutex::new(Some(Arc::clone(&table))));
        let residual = self.residual.as_ref().map(|processor| processor.fork()).transpose()?;
        let probe = JoinProbeStage::new(
            slot, self.plan.clone(), self.residual_columns.clone(), residual,
        )?;
        let reader = load.pair.probe.as_ref().map(open_reader).transpose()?;
        self.active = Some(ActivePartition { _pair: load.pair, probe, reader, input_ended: false });
        Ok(OperatorStep::Runnable)
    }

    fn step_partition(&mut self) -> Result<OperatorStep<Infallible>> {
        let mut work = self.partitioning.take().ok_or_else(|| VeinError::internal("join partition work disappeared"))?;
        match work.advance(&self.build_schema, &self.probe_schema, &self.tracker)? {
            Some(children) => {
                let build_rows = children.iter().filter_map(|pair| pair.build.as_ref())
                    .map(|run| run.rows).sum::<u64>();
                let probe_rows = children.iter().filter_map(|pair| pair.probe.as_ref())
                    .map(|run| run.rows).sum::<u64>();
                let build_bytes = children.iter().filter_map(|pair| pair.build.as_ref())
                    .map(|run| run.bytes).sum::<u64>();
                let probe_bytes = children.iter().filter_map(|pair| pair.probe.as_ref())
                    .map(|run| run.bytes).sum::<u64>();
                tracing::debug!(target: "vein.audit", event = "join_spill_partition_completed",
                    build_child_rows = build_rows, probe_child_rows = probe_rows,
                    build_child_bytes = build_bytes, probe_child_bytes = probe_bytes,
                    "join spill partition completed");
                self.jobs.extend(children.into_iter().filter(|pair| pair.build.is_some() || pair.probe.is_some()));
            }
            None => self.partitioning = Some(work),
        }
        Ok(OperatorStep::Runnable)
    }

    fn step_active(&mut self) -> Result<OperatorStep<Infallible>> {
        let active = self.active.as_mut().ok_or_else(|| VeinError::internal("join active partition disappeared"))?;
        match active.probe.step()? {
            OperatorStep::NeedsInput if !active.input_ended => {
                let input = match active.reader.as_mut().and_then(Iterator::next) {
                    Some(batch) => InputEvent::Batch(payload_view(
                        crate::pipeline::arrow_adapter::from_record_batch(batch.map_err(|error| {
                            VeinError::internal(format!("decode join probe run: {error}"))
                        })?)?, &self.probe_schema, &self.tracker,
                    )?),
                    None => {
                        active.input_ended = true;
                        InputEvent::EndOfInput
                    }
                };
                match active.probe.push_input(OperatorInputPort::new(0), input)? {
                    Handoff::Accepted => Ok(OperatorStep::Runnable),
                    Handoff::Retry(_) => Err(VeinError::internal("join partition probe rejected available input")),
                }
            }
            OperatorStep::Finished => {
                active.probe.take_local_state()?;
                self.active = None;
                Ok(OperatorStep::Runnable)
            }
            OperatorStep::Blocked(never) => match never {},
            other => Ok(other),
        }
    }

    pub(super) fn verify_finished(&mut self) -> Result<()> {
        if !self.finished || self.active.is_some() || self.loading.is_some() {
            return Err(VeinError::internal("spilled join state requested before completion"));
        }
        Ok(())
    }
}
