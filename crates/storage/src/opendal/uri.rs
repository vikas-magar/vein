use error::{Result, VeinError};
use opendal::{HttpTransporter, Operator, OperationContext};
use opendal_http_transport_reqwest::ReqwestTransport;
use std::sync::Once;
use url::Url;

use super::OpenDalServiceProvider;
use crate::StorageLocation;

/// OpenDAL provider for configured remote URI services enabled in this crate.
#[derive(Clone, Copy, Debug, Default)]
pub struct OpenDalUriProvider;

impl OpenDalUriProvider {
    /// Creates a provider for the enabled remote OpenDAL services.
    pub fn new() -> Self {
        Self
    }

    fn register_services() {
        static REGISTER: Once = Once::new();
        REGISTER.call_once(|| {
            let registry = opendal::OperatorRegistry::get();
            #[cfg(feature = "opendal-s3")]
            opendal::services::register_s3_service(registry);
            #[cfg(feature = "opendal-gcs")]
            opendal::services::register_gcs_service(registry);
            #[cfg(feature = "opendal-azblob")]
            opendal::services::register_azblob_service(registry);
            #[cfg(feature = "opendal-http")]
            opendal::services::register_http_service(registry);
        });
    }

    fn service_for(uri: &str) -> Option<&'static str> {
        let scheme = uri.split_once("://")?.0.to_ascii_lowercase();
        match scheme.as_str() {
            #[cfg(feature = "opendal-s3")]
            "s3" => Some("s3"),
            #[cfg(feature = "opendal-gcs")]
            "gs" | "gcs" => Some("gcs"),
            #[cfg(feature = "opendal-azblob")]
            "azblob" | "azure" => Some("azblob"),
            #[cfg(feature = "opendal-http")]
            "http" | "https" => Some("http"),
            _ => None,
        }
    }

    fn validate_config(service: &str, config: Vec<(String, String)>) -> Result<()> {
        match service {
            #[cfg(feature = "opendal-s3")]
            "s3" => super::options::validate::<opendal::services::S3Config>(config),
            #[cfg(feature = "opendal-gcs")]
            "gcs" => super::options::validate::<opendal::services::GcsConfig>(config),
            #[cfg(feature = "opendal-azblob")]
            "azblob" => super::options::validate::<opendal::services::AzblobConfig>(config),
            #[cfg(feature = "opendal-http")]
            "http" => super::options::validate::<opendal::services::HttpConfig>(config),
            _ => Err(VeinError::unsupported("OpenDAL service is not enabled", None)),
        }
    }

    fn open_uri(
        service: &str,
        location: &StorageLocation,
        options: &[(String, String)],
    ) -> Result<(StorageLocation, Operator)> {
        let StorageLocation::Uri(uri) = location else {
            return Err(VeinError::invalid_input("OpenDAL remote provider requires a URI"));
        };
        let parsed = Url::parse(uri)
            .map_err(|_| VeinError::invalid_input("invalid OpenDAL storage URI"))?;
        if parsed.query().is_some()
            || parsed.fragment().is_some()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return Err(VeinError::invalid_input(
                "OpenDAL storage URI cannot contain credentials, query, or fragment",
            ));
        }
        let mut config = Vec::<(String, String)>::new();
        let mut root = parsed.path().trim_matches('/').to_owned();
        match service {
            "s3" | "gcs" => {
                let bucket = parsed.host_str().filter(|host| !host.is_empty())
                    .ok_or_else(|| VeinError::invalid_input("storage URI must include a bucket"))?;
                config.push(("bucket".to_owned(), bucket.to_owned()));
            }
            "azblob" => {
                let container = parsed.host_str().filter(|host| !host.is_empty())
                    .ok_or_else(|| VeinError::invalid_input("storage URI must include a container"))?;
                config.push(("container".to_owned(), container.to_owned()));
            }
            "http" => {
                let mut endpoint = parsed.clone();
                let endpoint_path = if parsed.path().ends_with('/') {
                    parsed.path().to_owned()
                } else {
                    format!("{}/", parsed.path())
                };
                endpoint.set_path(&endpoint_path);
                endpoint.set_query(None);
                endpoint.set_fragment(None);
                config.push(("endpoint".to_owned(), endpoint.to_string()));
                root.clear();
            }
            _ => return Err(VeinError::unsupported("unsupported OpenDAL service", None)),
        }
        if !root.is_empty() {
            root = format!("/{root}/");
            config.push(("root".to_owned(), root));
        }
        let reserved = ["bucket", "container", "root"];
        let mut seen = Vec::<String>::new();
        for (key, value) in options {
            if reserved.iter().any(|reserved| key.eq_ignore_ascii_case(reserved)) {
                return Err(VeinError::invalid_input(format!(
                    "OpenDAL option '{key}' is fixed by the storage URI"
                )));
            }
            let key = if service == "s3"
                && (key.eq_ignore_ascii_case("anonymous")
                    || key.eq_ignore_ascii_case("allow_anonymous"))
            {
                if !matches!(value.as_str(), "true" | "false") {
                    return Err(VeinError::invalid_input(
                        "S3 anonymous option must be true or false",
                    ));
                }
                "skip_signature"
            } else {
                key
            };
            if config.iter().any(|(prior, _)| prior.eq_ignore_ascii_case(key))
                || seen.iter().any(|prior| prior.eq_ignore_ascii_case(key))
            {
                return Err(VeinError::invalid_input(format!(
                    "duplicate OpenDAL provider option '{key}'"
                )));
            }
            seen.push(key.to_owned());
            config.push((key.to_owned(), value.clone()));
        }
        if service == "azblob"
            && !config.iter().any(|(key, _)| {
                key.eq_ignore_ascii_case("endpoint")
                    || key.eq_ignore_ascii_case("azure_endpoint")
                    || key.eq_ignore_ascii_case("azure_storage_endpoint")
            })
        {
            if let Some(account) = config
                .iter()
                .find(|(key, _)| {
                    key.eq_ignore_ascii_case("account_name")
                        || key.eq_ignore_ascii_case("azure_storage_account_name")
                })
                .map(|(_, value)| value)
            {
                config.push((
                    "endpoint".to_owned(),
                    format!("https://{account}.blob.core.windows.net"),
                ));
            }
        }
        Self::validate_config(service, config.clone())?;
        Self::register_services();
        let operator = Operator::via_iter(service, config)
            .map_err(|_| VeinError::invalid_input("invalid OpenDAL provider configuration"))?
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(ReqwestTransport::default())),
            );
        let identity = StorageLocation::uri(uri.trim_end_matches('/').to_owned());
        Ok((identity, operator))
    }
}

impl OpenDalServiceProvider for OpenDalUriProvider {
    fn supports(&self, location: &StorageLocation) -> bool {
        matches!(location, StorageLocation::Uri(uri) if Self::service_for(uri).is_some())
    }

    fn open(&self, location: &StorageLocation) -> Result<(StorageLocation, Operator)> {
        self.open_with_options(location, &[])
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        options: &[(String, String)],
    ) -> Result<(StorageLocation, Operator)> {
        let service = match location {
            StorageLocation::Uri(uri) => Self::service_for(uri),
            StorageLocation::Local(_) => None,
        }
            .ok_or_else(|| VeinError::unsupported("no enabled OpenDAL URI service matches location", None))?;
        Self::open_uri(service, location, options)
    }
}

#[cfg(test)]
#[path = "uri_tests.rs"]
mod tests;
