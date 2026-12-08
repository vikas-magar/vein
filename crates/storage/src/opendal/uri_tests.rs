use super::*;

#[test]
fn registered_config_rejects_unknown_option_names() {
    let location = StorageLocation::uri("s3://example-bucket/data");
    let result = OpenDalUriProvider::new().open_with_options(
        &location,
        &[
            ("region".to_owned(), "us-east-1".to_owned()),
            ("not_a_real_opendal_option".to_owned(), "value".to_owned()),
        ],
    );
    assert!(result.is_err(), "unknown config key must not be ignored");
}

#[cfg(feature = "opendal-gcs")]
#[test]
fn gcs_config_schema_rejects_unknown_option_names() {
    let error = OpenDalUriProvider::new()
        .open_with_options(
            &StorageLocation::uri("gs://example-bucket/data"),
            &[("not_a_real_opendal_option".to_owned(), "private-value".to_owned())],
        )
        .err()
        .expect("unknown GCS option rejected");
    assert!(!error.to_string().contains("private-value"));
}

#[cfg(feature = "opendal-azblob")]
#[test]
fn azure_config_schema_rejects_unknown_option_names() {
    let error = OpenDalUriProvider::new()
        .open_with_options(
            &StorageLocation::uri("azblob://example-container/data"),
            &[("not_a_real_opendal_option".to_owned(), "private-value".to_owned())],
        )
        .err()
        .expect("unknown Azure option rejected");
    assert!(!error.to_string().contains("private-value"));
}

#[test]
fn registered_s3_config_accepts_its_native_aliases() {
    let location = StorageLocation::uri("s3://example-bucket/data");
    let result = OpenDalUriProvider::new().open_with_options(
        &location,
        &[
            ("aws_region".to_owned(), "us-east-1".to_owned()),
            ("anonymous".to_owned(), "true".to_owned()),
        ],
    );
    assert!(result.is_ok(), "native S3 aliases should reach OpenDAL config");
}

#[test]
fn s3_uri_provider_reports_invalid_anonymous_options() {
    let location = StorageLocation::uri("s3://example-bucket/data");
    for key in ["anonymous", "allow_anonymous"] {
        let error = OpenDalUriProvider::new()
            .open_with_options(&location, &[(key.to_owned(), "sometimes".to_owned())])
            .err()
            .expect("invalid anonymous option rejected");
        assert!(error
            .to_string()
            .contains("S3 anonymous option must be true or false"));
    }
}

#[cfg(feature = "opendal-gcs")]
#[test]
fn gcs_service_config_is_constructible_from_a_bucket_uri() {
    assert!(OpenDalUriProvider::new()
        .open(&StorageLocation::uri("gs://example-bucket/data"))
        .is_ok());
}

#[cfg(feature = "opendal-azblob")]
#[test]
fn azure_service_config_accepts_account_credentials() {
    let result = OpenDalUriProvider::new().open_with_options(
        &StorageLocation::uri("azblob://example-container/data"),
        &[
            ("account_name".to_owned(), "exampleaccount".to_owned()),
            (
                "account_key".to_owned(),
                "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=".to_owned(),
            ),
        ],
    );
    assert!(result.is_ok());
}

#[cfg(feature = "opendal-http")]
#[test]
fn http_uri_path_is_the_endpoint_prefix() {
    let location = StorageLocation::uri("http://127.0.0.1:3210/smoke");
    assert!(OpenDalUriProvider::new().open(&location).is_ok());
}

#[cfg(feature = "opendal-http")]
#[test]
fn http_config_schema_rejects_unknown_option_names() {
    let error = OpenDalUriProvider::new()
        .open_with_options(
            &StorageLocation::uri("https://example.invalid/files"),
            &[("not_a_real_opendal_option".to_owned(), "private-value".to_owned())],
        )
        .err()
        .expect("unknown HTTP option rejected");
    assert!(!error.to_string().contains("private-value"));
}

#[test]
fn provider_rejects_uri_credentials_and_query_without_echoing_them() {
    for uri in [
        "s3://user:private@example-bucket/data",
        "s3://example-bucket/data?token=private",
    ] {
        let error = OpenDalUriProvider::new()
            .open(&StorageLocation::uri(uri))
            .err()
            .expect("unsafe URI rejected");
        assert!(!error.to_string().contains("private"));
    }
}