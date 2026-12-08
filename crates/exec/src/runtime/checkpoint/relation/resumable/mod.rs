//! Resumable producer/replay adapters over shared checkpoint storage.
mod binding;
mod kernel;
mod source;

pub(crate) use binding::IntermediateSourceBinding;
pub(crate) use kernel::IntermediateRelationKernel;
