use std::path::Path;

use error::{Result, VeinError};
use storage::{StorageLocation, StorageObjectPath};

pub(super) fn split_object_url(
    url: &str,
) -> Result<(StorageLocation, StorageObjectPath, bool)> {
    if !url.contains("://") {
        return split_local_path(url);
    }
    let (scheme, rest) = url.split_once("://")
        .ok_or_else(|| VeinError::invalid_input("external source must be a provider URI"))?;
    if scheme.is_empty() || !scheme.as_bytes()[0].is_ascii_alphabetic()
        || !scheme.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"+.-".contains(&byte))
    {
        return Err(VeinError::invalid_input("external source URI has an invalid scheme"));
    }
    if scheme.eq_ignore_ascii_case("file") {
        if url.contains('?') || url.contains('#') {
            return Err(VeinError::invalid_input("external source URI cannot contain a query or fragment"));
        }
        #[cfg(target_arch = "wasm32")]
        return Err(VeinError::unsupported(
            "file URI sources require the native filesystem provider",
            None,
        ));
        #[cfg(not(target_arch = "wasm32"))]
        {
        let parsed = url::Url::parse(url)
            .map_err(|_| VeinError::invalid_input("external file URI is invalid"))?;
        if parsed.host_str().is_some_and(|host| !host.is_empty() && !host.eq_ignore_ascii_case("localhost"))
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return Err(VeinError::invalid_input(
                "external file URI cannot contain credentials or a remote host",
            ));
        }
        let path = parsed.to_file_path()
            .map_err(|_| VeinError::invalid_input("external file URI does not identify a local path"))?;
        return split_local_path(&path.to_string_lossy());
        }
    }
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let (authority, path) = rest.split_at(authority_end);
    if authority.contains('?') || authority.contains('#') {
        return Err(VeinError::invalid_input("external source authority cannot contain a query or fragment"));
    }
    if authority.contains('@') {
        return Err(VeinError::invalid_input("external source URI cannot embed credentials in its authority"));
    }
    let scheme = scheme.to_ascii_lowercase();
    let has_trailing_slash = path.ends_with('/');
    let path = path.trim_matches('/');
    if authority.is_empty() {
        return Err(VeinError::invalid_input("external source URI must include an authority"));
    }
    if path.contains('?') || path.contains('#') {
        return Err(VeinError::invalid_input("external source URI cannot contain a query or fragment"));
    }
    if has_dot_segments(path) {
        return Err(VeinError::invalid_input("external source URI cannot contain dot path segments"));
    }
    if path.is_empty() && !has_trailing_slash {
        return Err(VeinError::invalid_input("external source URI must identify an object or prefix"));
    }
    let is_prefix = has_trailing_slash || path.is_empty()
        || !path.rsplit('/').next().unwrap_or_default().to_ascii_lowercase().ends_with(".parquet");
    if is_prefix {
        return Ok((
            StorageLocation::uri(format!("{scheme}://{authority}")),
            StorageObjectPath::new(path),
            true,
        ));
    }
    let (parent, file) = path.rsplit_once('/').unwrap_or(("", path));
    if !file.to_ascii_lowercase().ends_with(".parquet") {
        return Err(VeinError::unsupported("external object URL must identify a Parquet file", None));
    }
    let root = if parent.is_empty() { format!("{scheme}://{authority}") }
        else { format!("{scheme}://{authority}/{parent}") };
    Ok((StorageLocation::uri(root), StorageObjectPath::new(file), false))
}

fn has_dot_segments(path: &str) -> bool {
    path.split('/').any(|segment| {
        let decoded_dots = segment.to_ascii_lowercase().replace("%2e", ".");
        decoded_dots == "." || decoded_dots == ".."
    })
}

fn split_local_path(path: &str) -> Result<(StorageLocation, StorageObjectPath, bool)> {
    let has_trailing_separator = path.ends_with(std::path::MAIN_SEPARATOR);
    let path = Path::new(path);
    let Some(file) = path.file_name().and_then(|name| name.to_str()) else {
        if path.is_absolute() && path.parent().is_none() {
            return Ok((StorageLocation::local(path), StorageObjectPath::new(""), true));
        }
        return Err(VeinError::invalid_input("external local path must identify a UTF-8 object or prefix"));
    };
    let root = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let is_prefix = has_trailing_separator || !file.to_ascii_lowercase().ends_with(".parquet");
    Ok((StorageLocation::local(root), StorageObjectPath::new(file), is_prefix))
}
