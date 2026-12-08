//! Configurable reader strategy; automatic mode remains the production default.
use common::Result;
use error::VeinError;
use parquet::arrow::arrow_reader::RowSelectionPolicy;

pub(super) fn configured() -> Result<RowSelectionPolicy> {
    match std::env::var("VEIN_PARQUET_SELECTION_POLICY") {
        Ok(value) => parse(&value),
        Err(std::env::VarError::NotPresent) => Ok(RowSelectionPolicy::default()),
        Err(_) => Err(VeinError::invalid_input("Parquet selection policy must be UTF-8")),
    }
}

fn parse(value: &str) -> Result<RowSelectionPolicy> {
    match value {
        "auto" => Ok(RowSelectionPolicy::default()),
        "selectors" => Ok(RowSelectionPolicy::Selectors),
        "mask" => Ok(RowSelectionPolicy::Mask),
        _ => Err(VeinError::invalid_input(
            "VEIN_PARQUET_SELECTION_POLICY must be auto, selectors, or mask",
        )),
    }
}

#[cfg(test)]
mod tests;
