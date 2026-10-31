use std::convert::Infallible;

use crate::pipeline::DataChunkView;
use crate::pipeline::resumable::{
    BatchProcessor, Handoff, InputEvent, LocalStateOperator, OperatorInputPort, OperatorStep,
    ResumableOperator,
};
use common::{Result, VeinError, cancellation::CancellationToken};

use super::super::IntermediateRelationSource;

/// One-batch-at-a-time checkpoint replay stage over the shared relation cursor.
pub(super) struct IntermediateSourceStage {
    source: IntermediateRelationSource,
    processor: Option<Box<dyn BatchProcessor>>,
    cancellation: CancellationToken,
    finished: bool,
}

impl IntermediateSourceStage {
    pub(super) fn new(
        source: IntermediateRelationSource,
        processor: Option<Box<dyn BatchProcessor>>,
        cancellation: CancellationToken,
    ) -> Self {
        Self { source, processor, cancellation, finished: false }
    }

    fn process(&mut self, view: DataChunkView) -> Result<OperatorStep<Infallible>> {
        match &mut self.processor {
            Some(processor) => Ok(match processor.process(view)? {
                Some(output) => OperatorStep::Output(output),
                None => OperatorStep::Runnable,
            }),
            None => Ok(OperatorStep::Output(view)),
        }
    }
}

impl ResumableOperator for IntermediateSourceStage {
    type WaitReason = Infallible;

    fn push_input(&mut self, _: OperatorInputPort, _: InputEvent) -> Result<Handoff<InputEvent>> {
        Err(VeinError::invalid_input("intermediate source does not accept upstream input"))
    }

    fn step(&mut self) -> Result<OperatorStep<Infallible>> {
        if self.finished {
            return Err(VeinError::internal("intermediate source already finished"));
        }
        if self.cancellation.is_cancelled() {
            self.finished = true;
            return Err(VeinError::cancelled());
        }
        match self.source.next_view()? {
            Some(view) => self.process(view),
            None => {
                self.finished = true;
                Ok(OperatorStep::Finished)
            }
        }
    }
}

impl LocalStateOperator for IntermediateSourceStage {
    type LocalState = ();

    fn take_local_state(&mut self) -> Result<()> {
        if !self.finished {
            return Err(VeinError::internal("intermediate source is not finished"));
        }
        Ok(())
    }
}
