use super::{Handoff, InputEvent, OperatorInputPort, OperatorStep};
use common::Result;
use std::any::Any;

mod adapter;
mod wait;

pub(crate) use adapter::OperatorAdapter;
pub use wait::WaitCategory;
pub use wait::ErasedWaitReason;

/// Stateful contract for one cooperative pipeline stage.
pub trait ResumableOperator: Send {
    /// Scheduler-specific signal identifying what must wake a blocked stage.
    type WaitReason: Any + Send;
    /// Returns a bounded diagnostic category; custom operators may specialize it.
    fn wait_category(&self, _reason: &Self::WaitReason) -> WaitCategory { WaitCategory::Other }
    /// Offers one owned input event; return it unchanged when not accepted.
    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>>;
    /// Performs one bounded unit of synchronous work.
    fn step(&mut self) -> Result<OperatorStep<Self::WaitReason>>;
}

/// Operator state returned after its stage finishes.
pub trait LocalStateOperator: ResumableOperator {
    /// State owned by one pipeline instance or worker.
    type LocalState: Any + Send;
    /// Transfers local state exactly once after completion.
    fn take_local_state(&mut self) -> Result<Self::LocalState>;
}

/// Object-safe execution boundary after one-time factory construction.
pub trait ErasedResumableOperator: Send {
    /// Offers one input event to this stage without losing ownership on retry.
    fn push_input(&mut self, port: OperatorInputPort, input: InputEvent) -> Result<Handoff<InputEvent>>;
    /// Performs one bounded synchronous step and reports typed scheduler waits.
    fn step(&mut self) -> Result<OperatorStep<ErasedWaitReason>>;
    /// Confirms that the downstream stage accepted the last output view.
    fn acknowledge_output(&mut self) -> Result<()>;
    /// Transfers worker-local state once, after the stage has finished.
    fn take_local_state(&mut self) -> Result<Box<dyn Any + Send>>;
}
