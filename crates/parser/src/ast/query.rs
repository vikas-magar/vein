use crate::ast::pipe_op::PipeOperator;
use crate::connection::ConnectionStatement;
use std::borrow::Cow;

/// A parsed top-level query or SQL-managed connection statement.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum QueryNode<'a> {
    /// A plain query to execute.
    Plain {
        /// The wrapped query.
        #[serde(borrow)]
        query: Query<'a>,
    },
    /// An `EXPLAIN <query>` statement: bind and display the plan only.
    Explain {
        /// The wrapped query.
        #[serde(borrow)]
        query: Box<Query<'a>>,
    },
    /// A SQL-managed storage connection statement.
    Connection(ConnectionStatement),
}

/// A parsed query: a source and a pipe pipeline.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Query<'a> {
    /// The table source.

    #[serde(borrow)]
    pub source: TableSource<'a>,
    /// The pipeline operators.

    #[serde(borrow)]
    pub pipes: Vec<PipeOperator<'a>>,
}

/// The left-hand side of a query: a table, object store, connection path, or subquery.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum TableSource<'a> {
    /// A base table reference. The name is a borrow of the input for simple
    /// identifiers, or an owned join of the parts for qualified names (e.g. `a.b`).
    Table {
        /// The table name.
        #[serde(borrow)]
        name: Cow<'a, str>,
        /// The optional alias.
        #[serde(borrow)]
        alias: Option<&'a str>,
    },
    /// An object store source referenced by URL, with inline options.
    ObjectStore {
        /// The store URL.
        #[serde(borrow)]
        url: &'a str,
        /// Inline options (e.g. format).
        #[serde(borrow)]
        inline_options: Vec<(&'a str, &'a str)>,
        /// The optional alias.
        #[serde(borrow)]
        alias: Option<&'a str>,
    },
    /// A subquery source.
    Subquery {
        /// The inner query.
        #[serde(borrow)]
        query: Box<Query<'a>>,
        /// The optional alias.
        #[serde(borrow)]
        alias: Option<&'a str>,
    },
    /// A path resolved relative to a named storage connection.
    Connection {
        /// The registered connection name.
        #[serde(borrow)]
        name: Cow<'a, str>,
        /// The path relative to the connection root.
        path: &'a str,
        /// Options overriding the connection defaults for this source.
        #[serde(borrow)]
        inline_options: Vec<(&'a str, &'a str)>,
        /// The optional alias.
        #[serde(borrow)]
        alias: Option<&'a str>,
    },
    /// A file set resolved relative to a named storage connection.
    Files {
        /// The registered connection name.
        #[serde(borrow)]
        name: Cow<'a, str>,
        /// The path relative to the connection root.
        path: &'a str,
        /// The optional alias.
        #[serde(borrow)]
        alias: Option<&'a str>,
    },
}

/// The kind of a `UNION`/`INTERSECT`/`EXCEPT` set operation.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SetOpKind {
    /// UNION
    Union,
    /// INTERSECT
    Intersect,
    /// EXCEPT
    Except,
}
