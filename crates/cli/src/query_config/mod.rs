use common::{Result, VeinError};

const DISPLAY_ROWS: usize = 1_000;
pub(super) const QUERY_USAGE: &str = "usage: vein \"FROM table |> SELECT *\"";

pub(super) fn query_argument(query: String) -> Result<String> {
    if query.is_empty() {
        Err(VeinError::invalid_input(QUERY_USAGE))
    } else {
        Ok(query)
    }
}

/// The pretty-render bound; `0` means render every row.
pub(super) fn display_row_limit() -> Option<usize> {
    match std::env::var("VEIN_DISPLAY_ROWS") {
        Ok(value) => match value.trim().parse::<usize>() {
            Ok(0) => None,
            Ok(limit) => Some(limit),
            Err(_) => Some(DISPLAY_ROWS),
        },
        Err(_) => Some(DISPLAY_ROWS),
    }
}
