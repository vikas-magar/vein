use std::any::Any;

/// Stable low-cardinality classification for scheduler wait diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WaitCategory {
    /// Waiting for source data or another I/O readiness event.
    Io,
    /// Waiting for bounded result-buffer admission.
    ResultCapacity,
    /// Waiting for a client to request or accept output.
    Consumer,
    /// Waiting for a non-I/O external resource.
    External,
    /// A custom wait without a more specific stable category.
    Other,
}

impl WaitCategory {
    /// Stable index into fixed-size per-category counter arrays.
    pub const fn index(self) -> usize {
        match self { Self::Io => 0, Self::ResultCapacity => 1, Self::Consumer => 2,
            Self::External => 3, Self::Other => 4 }
    }
    /// Bounded label suitable for structured diagnostic fields.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Io => "io",
            Self::ResultCapacity => "result_capacity",
            Self::Consumer => "consumer",
            Self::External => "external",
            Self::Other => "other",
        }
    }
}

/// Type-erased wait token with explicit diagnostics; payload ownership stays typed.
pub struct ErasedWaitReason {
    value: Box<dyn Any + Send>,
    category: WaitCategory,
}

impl ErasedWaitReason {
    pub(crate) fn new<T: Any + Send>(value: T, category: WaitCategory) -> Self {
        Self { value: Box::new(value), category }
    }
    /// Returns the stable diagnostic category attached before type erasure.
    pub fn category(&self) -> WaitCategory { self.category }
    /// Tests the retained reason type without consuming it.
    pub fn is<T: Any + Send>(&self) -> bool { self.value.is::<T>() }
    /// Recovers the original typed readiness reason.
    pub fn downcast<T: Any + Send>(self) -> common::Result<T> {
        self.value.downcast::<T>().map(|value| *value)
            .map_err(|_| common::VeinError::invalid_input("wait reason type does not match requested type"))
    }
}
