use super::{ConnectionOptionValue, ConnectionStatement, split_statements};

fn parse_connection(input: &str) -> Result<Option<ConnectionStatement>, crate::parser::ParseError> {
    match crate::Parser::new(input).parse_statement()? {
        crate::ast::query::QueryNode::Connection(statement) => Ok(Some(statement)),
        crate::ast::query::QueryNode::Plain { .. }
        | crate::ast::query::QueryNode::Explain { .. } => Ok(None),
    }
}

#[test]
fn parses_connection_statements_and_options() {
    assert_eq!(
        parse_connection("CREATE OR REPLACE CONNECTION tpch TO 's3://bucket/tpch' WITH (region = 'us-east-1', use_ssl = TRUE)")
            .expect("connection statement should parse"),
        Some(ConnectionStatement::Create {
            name: "tpch".into(), uri: "s3://bucket/tpch".into(),
            options: vec![
                ("region".into(), ConnectionOptionValue::Literal("us-east-1".into())),
                ("use_ssl".into(), ConnectionOptionValue::Literal("true".into())),
            ],
            replace: true,
        })
    );
    assert_eq!(
        parse_connection("SHOW CONNECTIONS").expect("SHOW CONNECTIONS should parse"),
        Some(ConnectionStatement::Show)
    );
    assert_eq!(
        parse_connection("DROP CONNECTION tpch").expect("DROP CONNECTION should parse"),
        Some(ConnectionStatement::Drop {
            name: "tpch".into()
        })
    );
    assert_eq!(
        parse_connection("DESCRIBE @tpch('nation/') WITH (format = 'parquet')")
            .expect("DESCRIBE connection should parse"),
        Some(ConnectionStatement::Describe {
            name: "tpch".into(),
            path: "nation/".into(),
            options: vec![("format".into(), "parquet".into())]
        })
    );
}

#[test]
fn ordinary_queries_are_not_connection_statements() {
    assert_eq!(
        parse_connection("FROM @tpch('nation/') |> SELECT *")
            .expect("ordinary query should parse"),
        None
    );
}

#[test]
fn main_statement_parser_returns_connection_ast_and_consumes_input() {
    let mut parser = crate::Parser::new("SHOW CONNECTIONS;");
    assert!(matches!(
        parser
            .parse_statement()
            .expect("SHOW CONNECTIONS statement should parse"),
        crate::ast::query::QueryNode::Connection(ConnectionStatement::Show)
    ));
    let mut parser = crate::Parser::new("SHOW CONNECTIONS garbage");
    assert!(parser.parse_statement().is_err());
}

#[test]
fn rejects_duplicate_options_and_trailing_input() {
    assert!(
        parse_connection("CREATE CONNECTION tpch TO 's3://b' WITH (region = 'a', REGION = 'b')")
            .is_err()
    );
    assert!(parse_connection("SHOW CONNECTIONS garbage").is_err());
}

#[test]
fn connection_options_accept_scalars_and_secret_references() {
    assert_eq!(
        parse_connection("CREATE CONNECTION s3 TO 's3://bucket' WITH (region = 'us-east-1', retries = 3, anonymous = FALSE, token = SECRET('aws-token'))")
            .expect("connection with scalar and secret options should parse"),
        Some(ConnectionStatement::Create {
            name: "s3".into(),
            uri: "s3://bucket".into(),
            options: vec![
                ("region".into(), ConnectionOptionValue::Literal("us-east-1".into())),
                ("retries".into(), ConnectionOptionValue::Literal("3".into())),
                ("anonymous".into(), ConnectionOptionValue::Literal("false".into())),
                ("token".into(), ConnectionOptionValue::Secret("aws-token".into())),
            ],
            replace: false,
        })
    );
    assert!(parse_connection("DESCRIBE @s3('') WITH (token = SECRET('aws-token'))").is_err());
}

#[test]
fn describe_options_accept_numeric_and_boolean_literals() {
    assert_eq!(
        parse_connection("DESCRIBE @s3('') WITH (version = -2.50, enabled = TRUE)")
            .expect("connection parsing should succeed"),
        Some(ConnectionStatement::Describe {
            name: "s3".into(),
            path: "".into(),
            options: vec![
                ("version".into(), "-2.50".into()),
                ("enabled".into(), "true".into())
            ],
        })
    );
}

#[test]
fn provider_options_parse_generically_for_remote_schemes() {
    for sql in [
        "CREATE CONNECTION gcs_data TO 'gs://bucket/data' WITH (credential = SECRET('gcs_json'), retries = 3)",
        "CREATE CONNECTION azure_data TO 'azblob://container/data' WITH (account_name = 'sample', account_key = SECRET('azure_key'), anonymous = FALSE)",
        "CREATE CONNECTION http_data TO 'https://host/data' WITH (custom_provider_option = 'value')",
    ] {
        assert!(matches!(
            parse_connection(sql).expect("provider options should parse"),
            Some(ConnectionStatement::Create { .. })
        ));
    }
}

#[test]
fn secret_references_do_not_contain_or_serialize_secret_values() {
    let statement = parse_connection(
        "CREATE CONNECTION secure TO 'gs://bucket' WITH (credential = SECRET('service_account'))",
    )
    .expect("secret reference should parse")
    .expect("connection AST");
    let serialized = serde_json::to_string(&statement).expect("serialize AST");
    assert!(serialized.contains("\"Secret\":\"service_account\""));
    assert!(!serialized.contains("\"Literal\""));
}

#[test]
fn splits_only_top_level_semicolons() {
    let sql = "SELECT ';' /* ; */; FROM t |> WHERE x IN (SELECT y;); -- tail";
    assert_eq!(
        split_statements(sql).expect("statement splitting should succeed"),
        vec!["SELECT ';' /* ; */", " FROM t |> WHERE x IN (SELECT y;)"]
    );
}

#[test]
fn reports_unclosed_delimiters() {
    assert!(split_statements("FROM t |> SELECT (x").is_err());
}
