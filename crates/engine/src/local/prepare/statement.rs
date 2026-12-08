use common::identifiers::RequestId;
use common::{Result, VeinError};
use parser::ast::query::QueryNode;
use tracing::Instrument;

use crate::local::LocalQueryEngine;

/// A parsed statement prepared for execution without reparsing.
pub enum PreparedStatement {
    /// A query awaiting profile capture or execution.
    Query(super::super::LocalQuery),
    /// A completed connection command with its metadata result cursor.
    Connection(crate::query::QueryHandle),
}

impl LocalQueryEngine {
    /// Parses once, then prepares a query or dispatches a connection command.
    pub async fn prepare_statement(&self, sql: &str) -> Result<PreparedStatement> {
        let request_id = RequestId::new();
        let prepare_started = common::time::Instant::now();
        let span = tracing::info_span!(
            target: "vein.audit",
            "query_prepare",
            request_id = %request_id,
        );
        let parse_started = common::time::Instant::now();
        let statement = parser::Parser::new(sql)
            .parse_statement()
            .map_err(|error| VeinError::planning(format!("query parse failed: {error}"), None))?;
        let parse_us = parse_started.elapsed().as_micros() as u64;

        match statement {
            QueryNode::Connection(connection) => self.execute_connection_statement(connection).await
                .map(PreparedStatement::Connection),
            statement => self.prepare_parsed_with_request_id(
                statement, request_id, prepare_started, parse_us,
            ).instrument(span).await.map(PreparedStatement::Query),
        }
    }
}