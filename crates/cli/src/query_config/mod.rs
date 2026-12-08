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

pub(super) struct QueryInput {
    pub(super) query: String,
    pub(super) secret_envs: Vec<(String, String)>,
}

pub(super) fn query_input(args: Vec<String>) -> Result<QueryInput> {
    let mut query_args = Vec::new();
    let mut secret_envs = Vec::new();
    let mut index = 0;
    while index < args.len() {
        if args[index] != "--secret-env" {
            query_args.push(args[index].clone());
            index += 1;
            continue;
        }
        index += 1;
        let binding = args.get(index).ok_or_else(|| {
            VeinError::invalid_input("usage: vein --secret-env NAME=ENV_VAR")
        })?;
        let (name, env_name) = binding.split_once('=').ok_or_else(|| {
            VeinError::invalid_input("secret environment binding must be NAME=ENV_VAR")
        })?;
        if name.is_empty() || env_name.is_empty() || env_name.contains('=') {
            return Err(VeinError::invalid_input(
                "secret environment binding must be NAME=ENV_VAR",
            ));
        }
        if secret_envs.iter().any(|(prior, _)| prior == name) {
            return Err(VeinError::invalid_input(format!(
                "secret '{name}' was configured more than once"
            )));
        }
        secret_envs.push((name.to_owned(), env_name.to_owned()));
        index += 1;
    }
    let query = match query_args.as_slice() {
        [flag, path] if flag == "--query-file" => std::fs::read_to_string(path)
            .map_err(|error| VeinError::io(format!("reading query file '{path}'"), error))?,
        [flag, ..] if flag == "--query-file" => {
            return Err(VeinError::invalid_input("usage: vein --query-file script.vein"));
        }
        _ => query_args.join(" "),
    };
    Ok(QueryInput { query: query_argument(query)?, secret_envs })
}

pub(super) fn resolve_secret_envs(
    secret_envs: &[(String, String)],
) -> Result<Vec<(String, String)>> {
    secret_envs.iter().map(|(name, env_name)| {
        let value = std::env::var(env_name).map_err(|_| {
            VeinError::invalid_input(format!(
                "environment variable '{env_name}' for secret '{name}' is unavailable"
            ))
        })?;
        Ok((name.clone(), value))
    }).collect()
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
