use super::{ConnectionOptionValue, ConnectionStatement, split_statements};

fn parse_connection(input: &str) -> Result<Option<ConnectionStatement>, crate::parser::ParseError> {
    match crate::Parser::new(input).parse_statement()? {
        crate::ast::query::QueryNode::Connection(statement) => Ok(Some(statement)),
        crate::ast::query::QueryNode::Plain { .. } | crate::ast::query::QueryNode::Explain { .. } => Ok(None),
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
    assert_eq!(parse_connection("SHOW CONNECTIONS").unwrap(), Some(ConnectionStatement::Show));
    assert_eq!(parse_connection("DROP CONNECTION tpch").unwrap(),
        Some(ConnectionStatement::Drop { name: "tpch".into() }));
    assert_eq!(parse_connection("DESCRIBE @tpch('nation/') WITH (format = 'parquet')").unwrap(),
        Some(ConnectionStatement::Describe { name: "tpch".into(), path: "nation/".into(),
            options: vec![("format".into(), "parquet".into())] }));
}

#[test]
fn ordinary_queries_are_not_connection_statements() {
    assert_eq!(parse_connection("FROM @tpch('nation/') |> SELECT *").unwrap(), None);
}

#[test]
fn main_statement_parser_returns_connection_ast_and_consumes_input() {
    let mut parser = crate::Parser::new("SHOW CONNECTIONS;");
    assert!(matches!(parser.parse_statement().unwrap(),
        crate::ast::query::QueryNode::Connection(ConnectionStatement::Show)));
    let mut parser = crate::Parser::new("SHOW CONNECTIONS garbage");
    assert!(parser.parse_statement().is_err());
}

#[test]
fn rejects_duplicate_options_and_trailing_input() {
    assert!(parse_connection("CREATE CONNECTION tpch TO 's3://b' WITH (region = 'a', REGION = 'b')").is_err());
    assert!(parse_connection("SHOW CONNECTIONS garbage").is_err());
}

#[test]
fn connection_options_accept_scalars_and_secret_references() {
    assert_eq!(
        parse_connection("CREATE CONNECTION s3 TO 's3://bucket' WITH (region = 'us-east-1', retries = 3, anonymous = FALSE, token = SECRET('aws-token'))").unwrap(),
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
        parse_connection("DESCRIBE @s3('') WITH (version = -2.50, enabled = TRUE)").unwrap(),
        Some(ConnectionStatement::Describe {
            name: "s3".into(),
            path: "".into(),
            options: vec![("version".into(), "-2.50".into()), ("enabled".into(), "true".into())],
        })
    );
}

#[test]
fn splits_only_top_level_semicolons() {
    let sql = "SELECT ';' /* ; */; FROM t |> WHERE x IN (SELECT y;); -- tail";
    assert_eq!(split_statements(sql).unwrap(), vec!["SELECT ';' /* ; */", " FROM t |> WHERE x IN (SELECT y;)"]);
}

#[test]
fn reports_unclosed_delimiters() {
    assert!(split_statements("FROM t |> SELECT (x").is_err());
}
