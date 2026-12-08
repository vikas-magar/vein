use std::pin::Pin;
use std::task::{Context, Poll};

use arrow::array::{ArrayRef, BooleanArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use common::cancellation::CancellationToken;
use common::identifiers::{QueryId, RequestId, StageId, TaskId};
use common::protocol::{
    DataSource, ExecuteTask, ExecutionMode, ExpressionProgram, PhysicalPlan,
    PhysicalPlanNode, PhysicalPlanOperator,
};
use exec::pipeline::arrow_adapter::from_record_batch;
use parser::{ConnectionOptionValue, ConnectionStatement};
use storage::{ProviderOptionValue, ReadStorageFactory};

use super::{ExternalSourceResolver, Result, StorageLocation, VeinError, VeinSchema, Arc};
use crate::local::LocalQueryEngine;
use crate::query::{QueryEvent, QueryExecution, QueryHandle, QueryKind, ResultBatch};

impl LocalQueryEngine {
    /// Inspects connection statements without applying CREATE or DROP changes.
    pub(in crate::local) async fn inspect_connection_statement(
        &self,
        statement: &ConnectionStatement,
    ) -> Result<VeinSchema> {
        let sources = self.connection_sources.as_ref().ok_or_else(|| {
            VeinError::unsupported("this session does not have a connection registry", None)
        })?;
        match statement {
            ConnectionStatement::Create { name, replace, .. } => {
                let managed = sources.registry.connections()?;
                let exists = sources.registry.connection_names().iter().any(|entry| entry == name);
                let can_replace = managed.iter().any(|entry| entry.name == *name);
                if exists && (!replace || !can_replace) {
                    return Err(VeinError::invalid_input(format!(
                        "storage connection '{name}' already exists"
                    )));
                }
            }
            ConnectionStatement::Show => {
                sources.registry.connections()?;
            }
            ConnectionStatement::Drop { name } => {
                if !sources.registry.connections()?.iter().any(|entry| entry.name == *name) {
                    return Err(VeinError::not_found(format!(
                        "storage connection '{name}' was not found"
                    )));
                }
            }
            ConnectionStatement::Describe { name, path, options } => {
                let options = describe_options(name, options)?;
                sources.resolve_connection(name, path, &options).await?;
            }
        }
        let schema = match statement {
            ConnectionStatement::Create { .. } | ConnectionStatement::Drop { .. } => {
                Schema::new(vec![text_field("connection"), text_field("status")])
            }
            ConnectionStatement::Show => Schema::new(vec![
                text_field("name"), text_field("provider"), text_field("root"),
            ]),
            ConnectionStatement::Describe { .. } => Schema::new(vec![
                text_field("name"), text_field("type"),
                Field::new("nullable", DataType::Boolean, false),
            ]),
        };
        VeinSchema::try_from(&schema)
    }

    pub(in crate::local) async fn execute_connection_statement(
        &self,
        statement: ConnectionStatement,
    ) -> Result<QueryHandle> {
        let sources = self.connection_sources.as_ref().ok_or_else(|| {
            VeinError::unsupported("this session does not have a connection registry", None)
        })?;
        let batch = match statement {
            ConnectionStatement::Create { name, uri, options, replace } => {
                let cursor = self.metadata_cursor(acknowledgement(&name, if replace { "replaced" } else { "created" })?)?;
                let options = options.into_iter().map(|(key, value)| (
                    key, match value {
                        ConnectionOptionValue::Literal(value) => ProviderOptionValue::Literal(value),
                        ConnectionOptionValue::Secret(name) => ProviderOptionValue::SecretRef(name),
                    },
                )).collect();
                sources.registry.create_uri_with_options(&name, &uri, options, replace)?;
                return Ok(cursor);
            }
            ConnectionStatement::Drop { name } => {
                let cursor = self.metadata_cursor(acknowledgement(&name, "dropped")?)?;
                sources.registry.drop_connection(&name)?;
                return Ok(cursor);
            }
            ConnectionStatement::Show => {
                let entries = sources.registry.connections()?;
                let mut providers = Vec::with_capacity(entries.len());
                let mut roots = Vec::with_capacity(entries.len());
                for entry in &entries {
                    match &entry.root {
                        StorageLocation::Local(path) => {
                            providers.push("file");
                            roots.push(path.to_string_lossy().into_owned());
                        }
                        StorageLocation::Uri(uri) => {
                            providers.push(uri.split_once("://").map_or("", |(scheme, _)| scheme));
                            roots.push(uri.to_string());
                        }
                    }
                }
                batch(
                    ["name", "provider", "root"].into_iter().map(text_field).collect(),
                    vec![
                        strings(entries.iter().map(|entry| entry.name.as_str())),
                        strings(providers),
                        strings(roots),
                    ],
                )?
            }
            ConnectionStatement::Describe { name, path, mut options } => {
                options = describe_options(&name, &options)?;
                let table = sources.resolve_connection(&name, &path, &options).await?;
                let schema = table.schema.to_arrow();
                batch(
                    vec![text_field("name"), text_field("type"), Field::new("nullable", DataType::Boolean, false)],
                    vec![
                        strings(schema.fields().iter().map(|field| field.name().as_str())),
                        strings(schema.fields().iter().map(|field| field.data_type().to_string())),
                        Arc::new(BooleanArray::from(schema.fields().iter().map(|field| field.is_nullable()).collect::<Vec<_>>())),
                    ],
                )?
            }
        };
        self.metadata_cursor(batch)
    }

    fn metadata_cursor(&self, batch: RecordBatch) -> Result<QueryHandle> {
        let schema = Arc::new(VeinSchema::try_from(batch.schema().as_ref())?);
        let task = ExecuteTask {
            request_id: RequestId::new(),
            query_id: QueryId::new(),
            task_id: TaskId::new(),
            stage_id: StageId::new(),
            attempt: 0,
            mode: ExecutionMode::Batch,
            statistics_context: None,
            plan: PhysicalPlan {
                root: Arc::new(PhysicalPlanNode {
                    output_schema: Arc::clone(&schema),
                    operator: PhysicalPlanOperator::Pipeline {
                        source: Arc::new(DataSource::Memory),
                        input_schema: Arc::clone(&schema),
                        program: Arc::new(ExpressionProgram::empty()),
                    },
                }),
            },
        };
        let resources = self.executor.create_query_resources(&task, CancellationToken::new())?;
        let batch = ResultBatch::account(from_record_batch(batch)?, resources.memory_tracker())?;
        QueryHandle::from_pinned(resources, schema, QueryKind::Rows, Box::pin(MetadataRows(Some(batch))))
    }
}

fn describe_options(
    name: &str,
    options: &[(String, String)],
) -> Result<Vec<(String, String)>> {
    if options.iter().any(|(key, _)| key.eq_ignore_ascii_case("connection")) {
        return Err(VeinError::invalid_input("the source reference already selects a connection"));
    }
    let mut options = options.to_vec();
    options.push(("connection".into(), name.to_owned()));
    Ok(options)
}

struct MetadataRows(Option<ResultBatch>);

impl QueryExecution for MetadataRows {
    fn poll_event(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<QueryEvent>> {
        Poll::Ready(Ok(self.0.take().map_or(
            QueryEvent::Complete { write_receipt: None },
            QueryEvent::Batch,
        )))
    }
}

fn text_field(name: &str) -> Field { Field::new(name, DataType::Utf8, false) }

fn strings<S: AsRef<str>>(values: impl IntoIterator<Item=S>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values))
}

fn acknowledgement(name: &str, status: &str) -> Result<RecordBatch> {
    batch(vec![text_field("connection"), text_field("status")], vec![strings([name]), strings([status])])
}

fn batch(fields: Vec<Field>, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| VeinError::internal(format!("building connection result: {error}")))
}
