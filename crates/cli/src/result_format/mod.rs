//! CLI output format selection and shared result encoding.

pub use result_encoding::json_lines::JsonLinesWriter as JsonRowsWriter;

use common::{Result, VeinError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OutputFormat {
    Pretty,
    JsonLines,
}

impl OutputFormat {
    pub(super) fn from_env() -> Result<Self> {
        match std::env::var("VEIN_OUTPUT_FORMAT").as_deref() {
            Ok("pretty") | Err(std::env::VarError::NotPresent) => Ok(Self::Pretty),
            Ok("jsonl") => Ok(Self::JsonLines),
            Ok(value) => Err(VeinError::invalid_input(format!(
                "unsupported VEIN_OUTPUT_FORMAT '{value}'; expected 'pretty' or 'jsonl'"
            ))),
            Err(std::env::VarError::NotUnicode(_)) => Err(VeinError::invalid_input(
                "VEIN_OUTPUT_FORMAT must be valid UTF-8",
            )),
        }
    }

    pub(super) fn is_json_lines(self) -> bool {
        matches!(self, Self::JsonLines)
    }
}
