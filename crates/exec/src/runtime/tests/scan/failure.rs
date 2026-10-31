use super::*;

#[tokio::test]
async fn multi_file_worker_failure_is_returned_without_waiting_on_blocked_senders() {
    let builder = Arc::new(MultiFileFeedBuilder::new());
    let runner = DefaultTaskExecutor::new(builder);
    let mut task = task();
    let schema = int64_schema();
    let input = plan_node(
        Arc::clone(&schema),
        PhysicalPlanOperator::Pipeline {
            source: Arc::new(DataSource::File(FileScanTask {
                files: vec!["1.parquet".into(), "invalid.parquet".into(), "2.parquet".into()],
                storage_metadata: Vec::new(),
                data_file_format: DataFileFormatId::new("parquet"),
                format_options: Vec::new(),
                column_encoding_hints: Vec::new(),
                byte_range: None,
                scan_unit_range: None,
                projected: Arc::clone(&schema),
                pushdown: None,
                task_id: TaskId::new(),
                catalog_snapshot: None,
                runtime_statistics: None,
            })),
            input_schema: Arc::clone(&schema),
            program: Arc::new(ExpressionProgram::empty()),
        },
    );
    task.plan = plan_with_input(&task, input);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        runner.execute(&task, CancellationToken::new()),
    ).await.expect("failed scan workers must not leave peers blocked")
        .expect_err("an invalid source work item should fail the task");
    assert!(result.to_string().contains("invalid value"));
}
