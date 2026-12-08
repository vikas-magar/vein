use super::query_config::{QUERY_USAGE, query_argument, query_input, resolve_secret_envs};
use common::VeinError;

#[test]
fn empty_query_argument_returns_central_input_error() {
    assert!(matches!(
        query_argument(String::new()),
        Err(VeinError::InvalidInput(message)) if message == QUERY_USAGE
    ));
}

#[test]
fn nonempty_query_argument_is_preserved() {
    let query = "FROM part |> SELECT *";
    assert_eq!(query_argument(query.to_owned()).unwrap(), query);
}

#[test]
fn secret_environment_bindings_are_removed_from_query_arguments() {
    let input = query_input(vec![
        "--secret-env".into(),
        "aws-token=VEIN_TEST_AWS_TOKEN".into(),
        "SHOW".into(),
        "CONNECTIONS".into(),
    ])
    .unwrap();
    assert_eq!(input.query, "SHOW CONNECTIONS");
    assert_eq!(input.secret_envs, vec![("aws-token".into(), "VEIN_TEST_AWS_TOKEN".into())]);
}

#[test]
fn secret_environment_bindings_reject_duplicates_and_missing_values() {
    assert!(query_input(vec!["--secret-env".into()]).is_err());
    assert!(query_input(vec![
        "--secret-env".into(), "token=TOKEN_ENV".into(),
        "--secret-env".into(), "token=OTHER_ENV".into(),
        "SELECT 1".into(),
    ]).is_err());
}

#[test]
fn missing_secret_environment_reports_only_names() {
    let input = vec![("private-key".into(), "VEIN_TEST_MISSING_SECRET_ENV_9C271".into())];
    let error = resolve_secret_envs(&input).unwrap_err().to_string();
    assert!(error.contains("private-key"));
    assert!(!error.contains("secret-value"));
}
