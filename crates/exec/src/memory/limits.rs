/// Per-execution budgets shared by all blocking operators.
///
/// These limits cover memory reservations and bytes written to temporary spill
/// runs. They exclude unrelated scan buffers and allocations internal to Arrow
/// before an array's reported footprint is available.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionResourceLimits {
    /// Maximum bytes reserved by blocking operator state.
    pub memory_bytes: usize,
    /// Maximum bytes retained across query spill runs.
    pub spill_disk_bytes: u64,
}

impl ExecutionResourceLimits {
    /// Configure memory and spill-disk budgets for one query execution.
    pub const fn new(memory_bytes: usize, spill_disk_bytes: u64) -> Self {
        Self { memory_bytes, spill_disk_bytes }
    }
}

impl Default for ExecutionResourceLimits {
    fn default() -> Self {
        Self::new(usize::MAX, u64::MAX)
    }
}
