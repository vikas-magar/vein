use error::{Result, VeinError};
use opendal::{Configurator, Operator, services::{S3, S3Config}};
use opendal_http_transport_reqwest::ReqwestTransport;

use super::OpenDalServiceProvider;
use crate::StorageLocation;

/// OpenDAL provider for native S3 and S3-compatible object storage.
#[derive(Clone, Default)]
pub struct S3OpenDalProvider {
    options: Vec<(String, String)>,
}

impl std::fmt::Debug for S3OpenDalProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3OpenDalProvider")
            .field(
                "option_names",
                &self.options.iter().map(|(key, _)| key).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl S3OpenDalProvider {
    /// Creates a provider using OpenDAL standard AWS credential resolution.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets an S3-compatible endpoint without storing credentials in the location.
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.set_option("endpoint", endpoint.into());
        self
    }

    /// Sets the signing region; omitted regions use OpenDAL standard resolution.
    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.set_option("region", region.into());
        self
    }

    /// Uses unsigned requests for public buckets, as required by browser demos.
    pub fn with_anonymous_access(mut self) -> Self {
        self.set_option("skip_signature", "true".to_owned());
        self
    }

    fn set_option(&mut self, key: &str, value: String) {
        if let Some((_, existing)) = self
            .options
            .iter_mut()
            .find(|(prior, _)| canonical_key(prior) == Some(key))
        {
            *existing = value;
        } else {
            self.options.push((key.to_owned(), value));
        }
    }
}

impl OpenDalServiceProvider for S3OpenDalProvider {
    fn supports(&self, location: &StorageLocation) -> bool {
        matches!(location, StorageLocation::Uri(uri) if uri.starts_with("s3://"))
    }

    fn open(&self, location: &StorageLocation) -> Result<(StorageLocation, Operator)> {
        self.open_configured(location)
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        options: &[(String, String)],
    ) -> Result<(StorageLocation, Operator)> {
        let mut configured = self.clone();
        let mut seen = Vec::<String>::new();
        for (key, value) in options {
            let canonical = canonical_key(key).ok_or_else(|| {
                VeinError::invalid_input(format!(
                    "unsupported or non-scalar S3 provider option '{key}'"
                ))
            })?;
            if seen
                .iter()
                .any(|prior| prior.eq_ignore_ascii_case(canonical))
            {
                return Err(VeinError::invalid_input(format!(
                    "duplicate S3 provider option '{canonical}'"
                )));
            }
            validate_value(key, canonical, value)?;
            seen.push(canonical.to_owned());
            if let Some((_, existing)) = configured
                .options
                .iter_mut()
                .find(|(configured_key, _)| canonical_key(configured_key) == Some(canonical))
            {
                *existing = value.clone();
            } else {
                configured
                    .options
                    .push((canonical.to_owned(), value.clone()));
            }
        }
        configured.open_configured(location)
    }
}

impl S3OpenDalProvider {
    fn open_configured(&self, location: &StorageLocation) -> Result<(StorageLocation, Operator)> {
        let (bucket, root) = parse_s3_location(location)?;
        let service_root = if root.is_empty() {
            "/".to_owned()
        } else {
            format!("/{root}/")
        };
        let mut options = self.options.clone();
        options.push(("bucket".to_owned(), bucket.to_owned()));
        options.push(("root".to_owned(), service_root.clone()));
        let context = opendal::OperationContext::new()
            .with_http_transport(opendal::HttpTransporter::new(ReqwestTransport::default()));
        let operator = if self.options.iter().all(|(key, _)| matches!(key.as_str(), "endpoint" | "region" | "skip_signature")) {
            let mut builder = S3::default().bucket(bucket).root(&service_root);
            for (key, value) in &self.options {
                builder = match key.as_str() {
                    "endpoint" => builder.endpoint(value),
                    "region" => builder.region(value),
                    "skip_signature" if value == "true" => builder.skip_signature(),
                    _ => builder,
                };
            }
            Operator::new(builder)
                .map_err(|_| VeinError::invalid_input("invalid S3 provider configuration"))?
        } else {
            let config = S3Config::from_iter(options)
                .map_err(|_| VeinError::invalid_input("invalid S3 provider configuration"))?;
            Operator::new(config.into_builder())
                .map_err(|_| VeinError::invalid_input("invalid S3 provider configuration"))?
        }
            .with_context(context);
        let identity = if root.is_empty() {
            format!("s3://{bucket}")
        } else {
            format!("s3://{bucket}/{root}")
        };
        Ok((StorageLocation::uri(identity), operator))
    }
}

fn canonical_key(key: &str) -> Option<&'static str> {
    let key = key.to_ascii_lowercase();
    Some(match key.as_str() {
        "anonymous" | "allow_anonymous" => "skip_signature",
        "aws_bucket" | "aws_bucket_name" | "bucket_name" | "bucket" | "root" => return None,
        "aws_endpoint" | "aws_endpoint_url" | "endpoint_url" => "endpoint",
        "aws_region" => "region",
        "aws_profile" => "profile",
        "aws_access_key_id" => "access_key_id",
        "aws_secret_access_key" => "secret_access_key",
        "aws_session_token" | "aws_token" | "token" => "session_token",
        "aws_server_side_encryption" => "server_side_encryption",
        "aws_sse_kms_key_id" => "server_side_encryption_aws_kms_key_id",
        "aws_sse_customer_key_base64" => "server_side_encryption_customer_key",
        "aws_virtual_hosted_style_request" | "virtual_hosted_style_request" => {
            "enable_virtual_host_style"
        }
        "aws_checksum_algorithm" => "checksum_algorithm",
        "aws_request_payer" | "request_payer" => "enable_request_payer",
        "endpoint"
        | "region"
        | "profile"
        | "access_key_id"
        | "secret_access_key"
        | "session_token"
        | "role_arn"
        | "external_id"
        | "role_session_name"
        | "assume_role_duration_seconds"
        | "disable_config_load"
        | "disable_ec2_metadata"
        | "skip_signature"
        | "server_side_encryption"
        | "server_side_encryption_aws_kms_key_id"
        | "server_side_encryption_customer_algorithm"
        | "server_side_encryption_customer_key"
        | "server_side_encryption_customer_key_md5"
        | "default_storage_class"
        | "enable_virtual_host_style"
        | "checksum_algorithm"
        | "disable_list_objects_v2"
        | "enable_request_payer"
        | "default_acl"
        | "enable_versioning"
        | "batch_max_operations"
        | "delete_max_size"
        | "disable_stat_with_override"
        | "disable_write_with_if_match"
        | "enable_write_with_append" => {
            return Some(match key.as_str() {
                "disable_config_load" => "disable_config_load",
                "disable_ec2_metadata" => "disable_ec2_metadata",
                "skip_signature" => "skip_signature",
                "server_side_encryption" => "server_side_encryption",
                "server_side_encryption_aws_kms_key_id" => "server_side_encryption_aws_kms_key_id",
                "server_side_encryption_customer_algorithm" => {
                    "server_side_encryption_customer_algorithm"
                }
                "server_side_encryption_customer_key" => "server_side_encryption_customer_key",
                "server_side_encryption_customer_key_md5" => {
                    "server_side_encryption_customer_key_md5"
                }
                "default_storage_class" => "default_storage_class",
                "enable_virtual_host_style" => "enable_virtual_host_style",
                "checksum_algorithm" => "checksum_algorithm",
                "disable_list_objects_v2" => "disable_list_objects_v2",
                "enable_request_payer" => "enable_request_payer",
                "default_acl" => "default_acl",
                "enable_versioning" => "enable_versioning",
                "batch_max_operations" => "batch_max_operations",
                "delete_max_size" => "delete_max_size",
                "disable_stat_with_override" => "disable_stat_with_override",
                "disable_write_with_if_match" => "disable_write_with_if_match",
                "enable_write_with_append" => "enable_write_with_append",
                _ => {
                    return Some(match key.as_str() {
                        "endpoint" => "endpoint",
                        "region" => "region",
                        "profile" => "profile",
                        "access_key_id" => "access_key_id",
                        "secret_access_key" => "secret_access_key",
                        "session_token" => "session_token",
                        "role_arn" => "role_arn",
                        "external_id" => "external_id",
                        "role_session_name" => "role_session_name",
                        "assume_role_duration_seconds" => "assume_role_duration_seconds",
                        _ => unreachable!(),
                    });
                }
            });
        }
        _ => return None,
    })
}

fn validate_value(input_key: &str, canonical_key: &str, value: &str) -> Result<()> {
    let valid = match canonical_key {
        "disable_config_load"
        | "disable_ec2_metadata"
        | "skip_signature"
        | "enable_virtual_host_style"
        | "disable_list_objects_v2"
        | "enable_request_payer"
        | "enable_versioning"
        | "disable_stat_with_override"
        | "disable_write_with_if_match"
        | "enable_write_with_append" => value.parse::<bool>().is_ok(),
        "assume_role_duration_seconds" => value.parse::<u32>().is_ok(),
        "batch_max_operations" | "delete_max_size" => value.parse::<usize>().is_ok(),
        _ => true,
    };
    if !valid {
        let message = if canonical_key == "skip_signature"
            && (input_key.eq_ignore_ascii_case("anonymous")
                || input_key.eq_ignore_ascii_case("allow_anonymous"))
        {
            "S3 anonymous option must be true or false".to_owned()
        } else {
            format!("invalid value for S3 provider option '{input_key}'")
        };
        return Err(VeinError::invalid_input(message));
    }
    Ok(())
}

fn parse_s3_location(location: &StorageLocation) -> Result<(&str, String)> {
    let StorageLocation::Uri(uri) = location else {
        return Err(VeinError::invalid_input(
            "S3 provider requires an s3:// location",
        ));
    };
    let path = uri
        .strip_prefix("s3://")
        .ok_or_else(|| VeinError::invalid_input("S3 provider requires an s3:// location"))?;
    let (bucket, root) = path.split_once("/").unwrap_or((path, ""));
    if bucket.is_empty()
        || bucket.contains("?")
        || bucket.contains("#")
        || root.contains("?")
        || root.contains("#")
    {
        return Err(VeinError::invalid_input(
            "S3 location must contain a bucket and a path without query or fragment",
        ));
    }
    let root = root.trim_matches(|character: char| character == char::from(47));
    Ok((bucket, root.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_provider_builds_a_root_scoped_anonymous_operator_without_embedded_credentials() {
        let location = StorageLocation::uri("s3://vein-data/tpch/");
        let (identity, _) = S3OpenDalProvider::new()
            .with_region("us-east-1")
            .with_anonymous_access()
            .open(&location)
            .expect("build S3 operator");
        assert_eq!(identity, StorageLocation::uri("s3://vein-data/tpch"));
    }

    #[test]
    fn s3_provider_rejects_locations_without_a_bucket() {
        assert!(
            S3OpenDalProvider::new()
                .open(&StorageLocation::uri("s3:///tpch"))
                .is_err()
        );
    }

    #[test]
    fn s3_provider_accepts_scalar_options_and_rejects_unsupported_values() {
        let location = StorageLocation::uri("s3://test-bucket/prefix");
        let options = vec![
            ("region".into(), "us-east-1".into()),
            ("endpoint".into(), "http://127.0.0.1:9000".into()),
            ("anonymous".into(), "false".into()),
            ("access_key_id".into(), "synthetic-access".into()),
            ("secret_access_key".into(), "synthetic-secret".into()),
            ("disable_config_load".into(), "true".into()),
        ];
        assert!(
            S3OpenDalProvider::new()
                .open_with_options(&location, &options)
                .is_ok()
        );
        assert!(
            S3OpenDalProvider::new()
                .with_region("us-west-2")
                .with_anonymous_access()
                .open_with_options(
                    &location,
                    &[
                        ("region".into(), "us-east-1".into()),
                        ("anonymous".into(), "false".into())
                    ],
                )
                .is_ok()
        );
        assert!(
            S3OpenDalProvider::new()
                .open_with_options(
                    &location,
                    &[
                        ("region".into(), "us-east-1".into()),
                        ("aws_region".into(), "us-west-2".into())
                    ],
                )
                .is_err()
        );
        for (key, value) in [
            ("skip_signature", "secret-value"),
            ("unknown", "anything"),
            ("assume_role_session_tags", "a=b"),
        ] {
            let error = S3OpenDalProvider::new()
                .open_with_options(&location, &[(key.into(), value.into())])
                .err()
                .expect("invalid setting");
            assert!(!error.to_string().contains(value));
        }
    }

    #[tokio::test]
    async fn s3_provider_signs_with_explicit_synthetic_credentials() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let count = stream.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..count]);
                if request.windows(4).any(|part| part == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
            let body = "<ListBucketResult><Name>signed-test</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            request
        });
        let location = StorageLocation::uri("s3://signed-test");
        let options = vec![
            ("endpoint".into(), endpoint),
            ("region".into(), "us-east-1".into()),
            ("access_key_id".into(), "synthetic-access".into()),
            ("secret_access_key".into(), "synthetic-secret".into()),
            ("disable_config_load".into(), "true".into()),
            ("disable_ec2_metadata".into(), "true".into()),
        ];
        let (_, operator) = S3OpenDalProvider::new()
            .open_with_options(&location, &options)
            .unwrap();
        operator.list("").await.unwrap();
        let request = server.await.unwrap();
        assert!(request.contains("authorization: aws4-hmac-sha256 credential=synthetic-access/"));
        assert!(request.contains("/us-east-1/s3/aws4_request"));
    }
}
