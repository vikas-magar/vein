use crate::pipeline::resumable::{Handoff, InputEvent, OperatorInputPort};
use common::{Result, VeinError};

pub(super) use super::SpilledJoinProbeStage;
use super::partition::SpillPair;

impl SpilledJoinProbeStage {
    pub(super) fn accept_input(
        &mut self,
        port: OperatorInputPort,
        input: InputEvent,
    ) -> Result<Handoff<InputEvent>> {
        if port.index() != 0 {
            return Err(VeinError::invalid_input("join spill probe accepts input port 0 only"));
        }
        if self.ended || self.finished {
            return Err(VeinError::invalid_input("join spill probe input is closed"));
        }
        match input {
            InputEvent::Batch(view) => {
                if !(self.null_aware_anti && self.build_has_null_keys) {
                    self.writer.as_mut()
                        .ok_or_else(|| VeinError::internal("join spill probe writer is missing"))?
                        .push(&view, &self.probe_keys)?;
                }
            }
            InputEvent::EndOfInput => {
                self.ended = true;
                if self.null_aware_anti && self.build_has_null_keys {
                    self.build_run = None;
                    self.writer = None;
                } else {
                    let probe = self.writer.take()
                        .ok_or_else(|| VeinError::internal("join spill probe writer is missing"))?
                        .finish()?;
                    let build = self.build_run.take()
                        .ok_or_else(|| VeinError::internal("join spill build run is missing"))?;
                    self.jobs.push_back(SpillPair { build: Some(build), probe: Some(probe), bit: 0 });
                }
            }
        }
        Ok(Handoff::Accepted)
    }
}
