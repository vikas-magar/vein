use binder::LogicalBinder;
use common::Result;
use plan::{PlanTraversal, VeinSchema};
use parser::ast::query::QueryNode;

use super::LocalQueryEngine;

impl LocalQueryEngine {
    /// Parses and binds a query for tooling, without optimization, planning or execution.
    /// Catalog providers may read schema metadata, but no scan operator is invoked.
    pub async fn inspect_query(&self, query: &str) -> Result<VeinSchema> {
        let statement = parser::Parser::new(query).parse_statement()?;
        let plan = match statement {
            QueryNode::Connection(connection) => {
                return self.inspect_connection_statement(&connection).await;
            }
            query => self.binder.bind(&query).await?,
        };
        Ok(plan.schema().clone())
    }

    /// Borrowed signatures from the actual function catalog shared with the binder.
    pub fn function_signatures(&self) -> Vec<(&str, &functions::FunctionSignature)> {
        self.binder.functions().list()
    }
}
