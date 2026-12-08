/// Connection statements and top-level SQL statement splitting.
mod split;
mod statement;
mod cursor;

/// A parsed storage-connection statement in the top-level query AST.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConnectionStatement {
    /// Register a storage connection.
    Create {
        /// Connection identifier.
        name: String,
        /// Storage root URI.
        uri: String,
        /// Connection-level options.
        options: Vec<(String, ConnectionOptionValue)>,
        /// Whether an existing definition may be replaced.
        replace: bool,
    },
    /// List registered storage connections.
    Show,
    /// Remove a registered storage connection.
    Drop {
        /// Connection identifier.
        name: String,
    },
    /// Describe a path relative to a registered connection.
    Describe {
        /// Connection identifier.
        name: String,
        /// Relative path to inspect.
        path: String,
        /// Options applied while inspecting the path.
        options: Vec<(String, String)>,
    },
}

/// A literal provider option or a reference to a separately stored secret.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConnectionOptionValue {
    /// A decoded SQL string or scalar text; booleans are lowercase.
    Literal(String),
    /// The name of a secret; resolution happens outside the parser.
    Secret(String),
}

pub use split::split_statements;
pub(crate) use statement::parse_tokens;

#[cfg(test)]
mod tests;
