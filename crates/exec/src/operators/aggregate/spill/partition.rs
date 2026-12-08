use super::*;
use crate::spill::{PendingSpillRun, SpillStream, SpillWriteHandle};

/// One repartition pass, retaining parent runs until both children commit.
pub(in crate::operators::aggregate) struct AggregatePartitionCursor {
    layout: AggregateSpillSchema,
    tracker: QueryMemoryTracker,
    runs: Vec<SpillRun>,
    run: usize,
    reader: Option<AggregateSpillReader<Box<dyn SpillStream>>>,
    pending_batch: Option<AggregateSpillBatchCursor>,
    writers: [Option<AggregateSpillWriter<SpillWriteHandle>>; 2],
    pending: [Option<PendingSpillRun>; 2],
    has_rows: [bool; 2],
    bit: u32,
    config: AggregateSpillExecutionConfig,
    #[cfg(test)]
    groups_processed_last_step: usize,
    finished: bool,
}
impl AggregatePartitionCursor {
    pub(in crate::operators::aggregate) fn new(layout: &AggregateSpillSchema,
                                               runs: Vec<SpillRun>, tracker: QueryMemoryTracker, bit: u32,
    ) -> Result<Self> {
        Self::with_config(layout, runs, tracker, bit, AggregateSpillExecutionConfig::default())
    }

    pub(in crate::operators::aggregate) fn with_config(
        layout: &AggregateSpillSchema,
        runs: Vec<SpillRun>,
        tracker: QueryMemoryTracker,
        bit: u32,
        config: AggregateSpillExecutionConfig,
    ) -> Result<Self> {
        if bit >= u64::BITS { return Err(VeinError::internal("aggregate spill partition bit is out of range")); }
        tracker.check_cancelled()?;
        let manager = tracker.spill_manager();
        let mut zero = manager.create_run()?;
        let mut one = manager.create_run()?;
        let target = layout.spill_workspace_target(&tracker);
        let writers = [Some(AggregateSpillWriter::new(layout, zero.writer()?, target)?),
            Some(AggregateSpillWriter::new(layout, one.writer()?, target)?)];
        Ok(Self {
            layout: layout.clone(),
            tracker,
            runs,
            run: 0,
            reader: None,
            pending_batch: None,
            writers,
            pending: [Some(zero), Some(one)],
            has_rows: [false; 2],
            bit,
            config,
            #[cfg(test)]
            groups_processed_last_step: 0,
            finished: false,
        })
    }

    /// Reads/writes at most one bounded IPC batch per step.
    pub(in crate::operators::aggregate) fn step(&mut self) -> Result<Option<[Option<SpillRun>; 2]>> {
        self.tracker.check_cancelled()?;
        #[cfg(test)]
        { self.groups_processed_last_step = 0; }
        if self.finished { return Err(VeinError::internal("aggregate partition cursor already finished")); }
        if self.pending_batch.is_some() {
            return self.process_pending_batch();
        }
        if self.reader.is_none() {
            if let Some(run) = self.runs.get(self.run) {
                self.reader = Some(self.layout.open_reader(run.open()?)?);
                return Ok(None);
            }
            let mut output = [None, None];
            for (index, slot) in output.iter_mut().enumerate() {
                let writer = self.writers[index].take().ok_or_else(|| VeinError::internal("partition writer missing"))?;
                let pending = self.pending[index].take().ok_or_else(|| VeinError::internal("partition run missing"))?;
                let run = pending.commit(writer.finish()?)?;
                if self.has_rows[index] { *slot = Some(run); }
            }
            self.finished = true;
            self.runs.clear();
            return Ok(Some(output));
        }
        let reader = self.reader.as_mut().ok_or_else(|| VeinError::internal("partition reader missing"))?;
        let Some(batch) = reader.next_batch_charged(&self.tracker)? else {
            self.reader = None;
            self.run += 1;
            return Ok(None);
        };
        self.pending_batch = Some(batch.into());
        Ok(None)
    }

    #[cfg(test)]
    pub(in crate::operators::aggregate) fn last_step_group_count(&self) -> usize {
        self.groups_processed_last_step
    }

    fn process_pending_batch(&mut self) -> Result<Option<[Option<SpillRun>; 2]>> {
        let bit = self.bit;
        let limit = self.config.groups_per_step();
        let (pending_batch, writers, has_rows) =
            (&mut self.pending_batch, &mut self.writers, &mut self.has_rows);
        let batch = pending_batch.as_mut()
            .ok_or_else(|| VeinError::internal("aggregate partition batch is missing"))?;
        let processed = batch.process_next(limit, |group, leases| {
            let side = usize::from(group.hash & (1_u64 << bit) != 0);
            writers[side].as_mut()
                .ok_or_else(|| VeinError::internal("partition writer missing"))?
                .push_retained(group, leases)?;
            has_rows[side] = true;
            Ok(())
        })?;
        #[cfg(test)]
        { self.groups_processed_last_step = processed; }
        #[cfg(not(test))]
        let _ = processed;
        if pending_batch.as_ref().is_some_and(AggregateSpillBatchCursor::is_empty) {
            *pending_batch = None;
        }
        for writer in self.writers.iter_mut().flatten() { writer.flush()?; }
        Ok(None)
    }
}

impl AggregateSpillSchema {
    pub(in crate::operators::aggregate) fn partition_runs(&self, runs: &[SpillRun],
                                                          tracker: &QueryMemoryTracker, bit: u32,
    ) -> Result<[Option<SpillRun>; 2]> {
        let mut cursor = AggregatePartitionCursor::new(self, runs.to_vec(), tracker.clone(), bit)?;
        loop { if let Some(output) = cursor.step()? { return Ok(output); } }
    }
}
