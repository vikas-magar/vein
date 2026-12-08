use super::*;

#[tokio::test]
async fn configured_memory_limit_reaches_resumable_aggregate_state() {
    let input = InputPlanFixture::Pipeline {
        source: DataSource::Memory,
            program: Arc::new(ExpressionProgram::empty()),
    };
    let aggregate = InputPlanFixture::Aggregate {
        input: Box::new(input),
        plan: AggregatePlan {
            groups: 0,
            estimated_groups: None,
            grouping_sets: Some(vec![Vec::new()]),
            emit_empty_group_on_empty_input: true,
            aggs: vec![AggOpCode::Count],
            aggregate_input_types: vec![VeinDataType::Int64],
            types: vec![VeinDataType::Int64],
        },
    };
    let mut task = task();
    set_input_plan(&mut task, aggregate);
    let runner = DefaultTaskExecutor::with_memory_limit(
        Arc::new(MemoryFeedBuilder::with_values(vec![1, 2, 3])),
        512,
    );

    let error = runner
        .execute(&task, CancellationToken::new())
        .await
        .expect_err("recursive aggregate must use the configured execution budget");
    assert_eq!(error.category(), error::ErrorCategory::Resource);
    let message = error.to_string();
    let resource_error = match &error {
        VeinError::External(external) => external
            .source_error()
            .downcast_ref::<Arc<VeinError>>()
            .map(Arc::as_ref),
        direct => Some(direct),
    }
    .expect("resource error retains its typed execution cause");
    assert!(
        matches!(resource_error, VeinError::ResourceExhausted {
            resource, requested, limit: 512, unit: error::ResourceUnit::Bytes,
        } if resource == "aggregate group state" && *requested > 0),
        "expected a bounded aggregate-state memory error, received {error:?}"
    );
    assert!(
        message.contains("Resource exhausted: aggregate group state, requested "),
        "resource errors should identify the bounded state concisely: {message}"
    );
    assert!(message.ends_with("bytes, limit 512 bytes"), "{message}");
    assert!(!message.contains("PhysicalPlanOperator"), "{message}");
}
