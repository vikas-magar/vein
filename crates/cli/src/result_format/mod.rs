//! CLI output format selection and shared result encoding.

pub use result_encoding::json_lines::JsonLinesWriter as JsonRowsWriter;

use common::{Result, VeinError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OutputFormat {
    Pretty,
    JsonLines,
    Timing,
}

impl OutputFormat {
    pub(super) fn from_env() -> Result<Self> {
        match std::env::var("VEIN_OUTPUT_FORMAT").as_deref() {
            Ok("pretty") | Err(std::env::VarError::NotPresent) => Ok(Self::Pretty),
            Ok("jsonl") => Ok(Self::JsonLines),
            Ok("timing") => Ok(Self::Timing),
            Ok(value) => Err(VeinError::invalid_input(format!(
                "unsupported VEIN_OUTPUT_FORMAT '{value}'; expected 'pretty', 'jsonl' or 'timing'"
            ))),
            Err(std::env::VarError::NotUnicode(_)) => Err(VeinError::invalid_input(
                "VEIN_OUTPUT_FORMAT must be valid UTF-8",
            )),
        }
    }

    pub(super) fn is_json_lines(self) -> bool {
        matches!(self, Self::JsonLines)
    }

    pub(super) fn is_timing_only(self) -> bool {
        matches!(self, Self::Timing)
    }

    pub(super) fn emits_timing(self) -> bool {
        matches!(self, Self::JsonLines | Self::Timing)
    }
}

#[cfg(test)]
mod tests;
