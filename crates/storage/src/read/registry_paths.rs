use std::path::{Component, Path, PathBuf};

use error::{Result, VeinError};

use super::{StorageLocation, StorageObjectPath};

pub(super) fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-') {
        return Err(VeinError::invalid_input("connection name must use letters, digits, underscore, or hyphen"));
    }
    Ok(())
}

pub(super) fn validate_option_keys(options: &[(String, String)]) -> Result<()> {
    for (index, (key, _)) in options.iter().enumerate() {
        if key.trim().is_empty() || options[..index].iter().any(|(prior, _)| prior.eq_ignore_ascii_case(key)) {
            return Err(VeinError::invalid_input("connection options must have unique non-empty names"));
        }
    }
    Ok(())
}

pub(super) fn safe_relative(path: &str) -> bool {
    if path.starts_with('/') || path.contains('\\') { return false; }
    let path = path.strip_suffix('/').unwrap_or(path);
    path.is_empty() || path.split('/').all(|part| !part.is_empty() && part != "." && part != "..")
}

pub(super) fn normalize_location(location: StorageLocation) -> Result<StorageLocation> {
    match location {
        StorageLocation::Uri(uri) => {
            let value = uri.trim_end_matches('/');
            if value.is_empty() { return Err(VeinError::invalid_input("connection URI cannot be empty")); }
            Ok(StorageLocation::uri(value))
        }
        StorageLocation::Local(path) => {
            let mut normalized = PathBuf::new();
            for component in path.components() {
                match component {
                    Component::CurDir => {},
                    Component::ParentDir => { normalized.pop(); },
                    other => normalized.push(other.as_os_str()),
                }
            }
            if normalized.as_os_str().is_empty() { normalized.push("."); }
            Ok(StorageLocation::local(canonicalize_existing_ancestor(&normalized)))
        }
    }
}

fn canonicalize_existing_ancestor(path: &Path) -> PathBuf {
    let mut ancestor = path;
    let mut suffix = Vec::new();
    while !ancestor.exists() {
        let Some(name) = ancestor.file_name() else { break; };
        suffix.push(name.to_os_string());
        let Some(parent) = ancestor.parent() else { break; };
        ancestor = parent;
    }
    let mut normalized = std::fs::canonicalize(ancestor).unwrap_or_else(|_| ancestor.to_path_buf());
    for part in suffix.iter().rev() { normalized.push(part); }
    normalized
}

pub(super) fn scope_from_location(root: &StorageLocation, requested: &StorageLocation) -> Result<Option<StorageObjectPath>> {
    let root = normalize_location(root.clone())?;
    let requested = normalize_location(requested.clone())?;
    let scope = match (&root, &requested) {
        (StorageLocation::Local(root), StorageLocation::Local(requested)) => {
            if root == requested || requested.starts_with(root) {
                None
            } else if let Ok(relative) = root.strip_prefix(requested) {
                Some(relative.to_str().ok_or_else(|| VeinError::invalid_input("connection path is not UTF-8"))?.replace('\\', "/"))
            } else {
                return Err(VeinError::invalid_input("requested storage location is outside the connection root"));
            }
        }
        (StorageLocation::Uri(root), StorageLocation::Uri(requested)) => {
            let root = root.as_ref();
            let requested = requested.as_ref();
            if root == requested || requested.strip_prefix(root).is_some_and(|tail| tail.starts_with('/')) {
                None
            } else if let Some(tail) = root.strip_prefix(requested) {
                if tail.starts_with('/') { Some(tail.trim_start_matches('/').to_owned()) }
                else { return Err(VeinError::invalid_input("requested storage location is outside the connection root")); }
            } else {
                return Err(VeinError::invalid_input("requested storage location is outside the connection root"));
            }
        }
        _ => return Err(VeinError::invalid_input("requested storage location has a different kind than the connection root")),
    };
    Ok(scope.map(StorageObjectPath::new))
}
