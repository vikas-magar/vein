use super::*;
use crate::memory::ExecutionResourceLimits;
use crate::pipeline::resumable::executable::PipelineOperatorState;
use super::super::ScanCursor;
use crate::pipeline::{DataChunkView, Source};
use crate::runtime::filter::{RuntimeFilter, RuntimeFilterRegistry, RuntimeFilterSet};
use crate::runtime::{ExecutorBuilder, QueryExecutionResources};
use arrow::array::BooleanArray;
use common::cancellation::CancellationToken;
use common::identifiers::{QueryId, RequestId, StageId, TaskId};
use common::protocol::{DataFileFormatId, ExecuteTask, ExecutionMode, ExpressionProgram,
    FileScanTask, PhysicalPlan, PhysicalPlanNode, PhysicalPlanOperator};
use common::protocol::extension::{OperatorNodeId, OperatorRole};
use common::protocol::pipeline_graph::PipelinePhase;
use common::Result;
use std::sync::Mutex;
use types::{ColumnId, ResolvedColumn, VeinDataType, VeinSchema};

#[derive(Default)]
struct Seen {
    planned: Mutex<Vec<Vec<&'static str>>>,
    opened: Mutex<Vec<Vec<&'static str>>>,
}

struct FilterBuilder(Arc<Seen>);

impl ExecutorBuilder for FilterBuilder {
    fn partition_scan_source_with_runtime_filters(
        &self, source: &common::protocol::DataSource, _: usize, filters: Option<&RuntimeFilterSet>,
    ) -> Result<Vec<common::protocol::DataSource>> {
        self.0.planned.lock().unwrap().push(filters.map_or_else(Vec::new, RuntimeFilterSet::names));
        Ok(vec![source.clone()])
    }
    fn build_source(&self, _: &common::protocol::DataSource, _: TaskId, _: u32) -> Result<Box<dyn Source>> {
        Ok(Box::new(EmptySource))
    }
    fn build_source_with_runtime_filters(
        &self, _: &common::protocol::DataSource, _: TaskId, _: u32, filters: &RuntimeFilterSet,
    ) -> Result<Box<dyn Source>> {
        self.0.opened.lock().unwrap().push(filters.names());
        Ok(Box::new(EmptySource))
    }
}

struct EmptySource;

impl Source for EmptySource {
    fn into_cursor(self: Box<Self>) -> Result<ScanCursor<'static>> {
        Ok(Box::pin(futures::stream::empty()))
    }
}

#[derive(Debug)]
struct PassFilter;

impl RuntimeFilter for PassFilter {
    fn name(&self) -> &'static str { "late_join_filter" }
    fn required_columns(&self) -> &[ColumnId] { &[] }
    fn memory_bytes(&self) -> usize { 0 }
    fn evaluate(&self, view: &DataChunkView, _: &[usize]) -> Result<BooleanArray> {
        Ok(BooleanArray::from(vec![true; view.num_rows()]))
    }
}

fn binding(registry: Arc<RuntimeFilterRegistry>, seen: Arc<Seen>) -> (Arc<dyn PipelineOperatorState>, ExecuteTask) {
    let schema = Arc::new(VeinSchema::new(vec![Arc::new(ResolvedColumn::new(
        ColumnId(1), "key", None, VeinDataType::Int64,
    ))]));
    let format = DataFileFormatId::new("filter_test");
    let task = TaskId::new();
    let scan = FileScanTask {
        files: vec!["memory://orders".into()], storage_metadata: vec![], data_file_format: format,
        format_options: vec![], column_encoding_hints: vec![], byte_range: None, scan_unit_range: None,
        projected: Arc::clone(&schema), pushdown: None, task_id: TaskId::new(),
        catalog_snapshot: None, runtime_statistics: None,
    };
    let source = Arc::new(common::protocol::DataSource::File(scan.clone()));
    let root = Arc::new(PhysicalPlanNode {
        output_schema: Arc::clone(&schema),
        operator: PhysicalPlanOperator::Pipeline {
            source: Arc::clone(&source), input_schema: Arc::clone(&schema),
            program: Arc::new(ExpressionProgram::empty()),
        },
    });
    let task = ExecuteTask {
        request_id: RequestId::new(), mode: ExecutionMode::Batch, task_id: task, attempt: 0,
        query_id: QueryId::new(), stage_id: StageId::new(), plan: PhysicalPlan { root }, statistics_context: None,
    };
    let scope = Arc::new(QueryExecutionResources::new(
        &task, ExecutionResourceLimits::default(), CancellationToken::new(),
        Arc::new(crate::spill::LocalSpillStorage::new()),
    ).unwrap());
    let builder: Arc<dyn ExecutorBuilder> = Arc::new(FilterBuilder(Arc::clone(&seen)));
    let state = ScanPipelineBinding::new(
        builder, source, &task, scope, Some((registry, OperatorNodeId::new(41))),
        Arc::new(crate::pipeline::resumable::OperatorMetadata::new(
            OperatorNodeId::new(41), OperatorRole::Source, vec![], Some(Arc::new(schema.to_arrow())),
        ).unwrap()), None,
    ).unwrap();
    (state, task)
}

#[test]
fn filter_published_after_binding_reaches_scan_planning_and_reader() {
    let registry = Arc::new(RuntimeFilterRegistry::default());
    let seen = Arc::new(Seen::default());
    // The binding is prepared before the join build publishes its result.
    let (state, _) = binding(Arc::clone(&registry), Arc::clone(&seen));
    assert!(seen.planned.lock().unwrap().is_empty());
    let filters = Arc::new(RuntimeFilterSet::new(vec![Arc::new(PassFilter)]));
    registry.publish(OperatorNodeId::new(41), filters).unwrap();

    let mut stage = state.create_stage(PipelinePhase::Source).unwrap();
    assert!(matches!(stage.step().unwrap(), crate::pipeline::resumable::OperatorStep::Finished));
    assert_eq!(*seen.planned.lock().unwrap(), vec![vec!["late_join_filter"]]);
    assert_eq!(*seen.opened.lock().unwrap(), vec![vec!["late_join_filter"]]);
}
