use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use error::{Result, VeinError};

use super::scoped::ScopedReadStorage;
use super::{ReadStorage, ReadStorageFactory, StorageLocation, StorageObjectPath};

/// Metadata property used to pin a managed connection revision through query planning.
pub const CONNECTION_REVISION_PROPERTY: &str = "storage.connection_revision";
/// Internal scan option carrying the planned managed connection revision.
pub const CONNECTION_REVISION_OPTION: &str = "__storage_connection_revision";

#[path = "registry_factory.rs"]
mod registry_factory;
#[path = "registry_paths.rs"]
mod registry_paths;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Public metadata for one managed storage connection.
pub struct ConnectionInfo {
    /// Stable connection name used by queries and storage factories.
    pub name: String,
    /// Authority root used to scope object paths for this connection.
    pub root: StorageLocation,
}

#[derive(Clone)]
pub(super) struct ManagedConnection {
    pub(super) info: ConnectionInfo,
    pub(super) options: Vec<(String, ProviderOptionValue)>,
}

/// Provider option value stored by a managed connection.
#[derive(Clone, PartialEq, Eq)]
pub enum ProviderOptionValue {
    /// A non-secret provider setting.
    Literal(String),
    /// A reference to a value held in this registry's session secret store.
    SecretRef(String),
}

/// Secret values and connection revisions share a lock for coherent snapshots.
pub(super) struct RegistryState {
    pub(super) connections: HashMap<String, ManagedConnection>,
    secrets: HashMap<String, String>,
    pub(super) revision: u64,
}

/// Reusable read-storage factory with replaceable, root-scoped named connections.
pub struct ConnectionRegistry {
    pub(super) base: Arc<dyn ReadStorageFactory>,
    pub(super) state: RwLock<RegistryState>,
}

impl ConnectionRegistry {
    /// Creates a registry layered over an application-provided storage factory.
    pub fn new(base: Arc<dyn ReadStorageFactory>) -> Self {
        Self {
            base,
            state: RwLock::new(RegistryState { connections: HashMap::new(), secrets: HashMap::new(), revision: 1 }),
        }
    }

    /// Adds or replaces a named root after validating it with the underlying provider.
    pub fn create(
        &self,
        name: &str,
        root: StorageLocation,
        options: Vec<(String, String)>,
        replace: bool,
    ) -> Result<()> {
        self.create_with_options(name, root, options.into_iter().map(|(key, value)| (key, ProviderOptionValue::Literal(value))).collect(), replace)
    }

    /// Adds or replaces a connection with literal options and named secret references.
    pub fn create_with_options(&self, name: &str, root: StorageLocation, options: Vec<(String, ProviderOptionValue)>, replace: bool) -> Result<()> {
        registry_paths::validate_name(name)?;
        for (_, value) in &options {
            if let ProviderOptionValue::SecretRef(secret) = value {
                registry_paths::validate_name(secret)?;
            }
        }
        let literal_options = options.iter().map(|(key, value)| (key.clone(), match value {
            ProviderOptionValue::Literal(value) => value.clone(),
            ProviderOptionValue::SecretRef(_) => String::new()
        })).collect::<Vec<_>>();
        registry_paths::validate_option_keys(&literal_options)?;
        let root = registry_paths::normalize_location(root)?;
        let (resolved, snapshot_revision) = {
            let state = self.state.read().map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
            (resolve_options(&options, &state.secrets)?, state.revision)
        };
        self.base.open_with_options(&root, None, &resolved)?;
        let mut state = self.state.write()
            .map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        if state.revision != snapshot_revision { return Err(VeinError::invalid_input("connection secrets changed while validating provider options")); }
        if state.connections.contains_key(name) && !replace {
            return Err(VeinError::invalid_input(format!("storage connection '{name}' already exists")));
        }
        if !state.connections.contains_key(name) && self.base.connection_names().iter().any(|value| value == name) {
            return Err(VeinError::invalid_input(format!("storage connection '{name}' is already configured")));
        }
        state.revision += 1;
        state.connections.insert(name.to_owned(), ManagedConnection {
            info: ConnectionInfo { name: name.to_owned(), root },
            options,
        });
        Ok(())
    }

    /// Adds a provider URI root or a native file URI root.
    pub fn create_uri(
        &self,
        name: &str,
        uri: &str,
        options: Vec<(String, String)>,
        replace: bool,
    ) -> Result<()> {
        if uri.contains('?') || uri.contains('#') || uri.trim().is_empty() {
            return Err(VeinError::invalid_input("connection URI must not contain a query or fragment"));
        }
        if uri.starts_with("file:") {
            #[cfg(target_arch = "wasm32")]
            return Err(VeinError::unsupported("file URI connections require the native filesystem provider", None));
            #[cfg(not(target_arch = "wasm32"))]
            {
                let parsed = url::Url::parse(uri)
                    .map_err(|error| VeinError::invalid_input(format!("invalid file URI: {error}")))?;
                let path = parsed.to_file_path()
                    .map_err(|_| VeinError::invalid_input("file URI does not identify a supported local path"))?;
                return self.create(name, StorageLocation::local(path), options, replace);
            }
        }
        self.create(name, StorageLocation::uri(uri.trim_end_matches('/')), options, replace)
    }

    /// Adds a provider URI root with typed options.
    pub fn create_uri_with_options(&self, name: &str, uri: &str, options: Vec<(String, ProviderOptionValue)>, replace: bool) -> Result<()> {
        if uri.contains('?') || uri.contains('#') || uri.trim().is_empty() { return Err(VeinError::invalid_input("connection URI must not contain a query or fragment")); }
        if uri.starts_with("file:") {
            #[cfg(target_arch = "wasm32")]
            return Err(VeinError::unsupported("file URI connections require the native filesystem provider", None));
            #[cfg(not(target_arch = "wasm32"))]
            {
                let parsed = url::Url::parse(uri).map_err(|_| VeinError::invalid_input("invalid file URI"))?;
                let path = parsed.to_file_path().map_err(|_| VeinError::invalid_input("file URI does not identify a supported local path"))?;
                return self.create_with_options(name, StorageLocation::local(path), options, replace);
            }
        }
        self.create_with_options(name, StorageLocation::uri(uri.trim_end_matches('/')), options, replace)
    }

    /// Stores or replaces a session secret and invalidates managed connection revisions.
    pub fn set_secret(&self, name: &str, value: &str) -> Result<()> {
        registry_paths::validate_name(name)?;
        let mut state = self.state.write().map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        state.secrets.insert(name.to_owned(), value.to_owned());
        state.revision += 1;
        Ok(())
    }

    /// Removes a session secret and invalidates managed connection revisions.
    pub fn remove_secret(&self, name: &str) -> Result<()> {
        let mut state = self.state.write().map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        if state.secrets.remove(name).is_none() { return Err(VeinError::not_found(format!("secret '{name}' was not found"))); }
        state.revision += 1;
        Ok(())
    }

    /// Returns sorted session secret names without exposing their values.
    pub fn secret_names(&self) -> Result<Vec<String>> {
        let state = self.state.read().map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        let mut names = state.secrets.keys().cloned().collect::<Vec<_>>();
        names.sort();
        Ok(names)
    }

    /// Returns a session secret to trusted engine code.
    pub fn lookup_secret(&self, name: &str) -> Result<String> {
        self.state.read().map_err(|_| VeinError::internal("connection registry lock poisoned"))?.secrets.get(name).cloned().ok_or_else(|| VeinError::not_found(format!("secret '{name}' was not found")))
    }

    /// Removes a managed connection by name.
    pub fn drop_connection(&self, name: &str) -> Result<()> {
        let mut state = self.state.write()
            .map_err(|_| VeinError::internal("connection registry lock poisoned"))?
            ;
        let removed = state.connections.remove(name);
        if removed.is_none() {
            return Err(VeinError::not_found(format!("storage connection '{name}' was not found")));
        }
        state.revision += 1;
        Ok(())
    }

    /// Returns managed connection names and roots, sorted by name.
    pub fn connections(&self) -> Result<Vec<ConnectionInfo>> {
        let state = self.state.read()
            .map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        let mut values = state.connections.values().map(|entry| entry.info.clone()).collect::<Vec<_>>();
        values.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(values)
    }

    /// Resolves a safe relative object path beneath a managed connection root.
    pub fn resolve(&self, name: &str, relative: &str) -> Result<(StorageLocation, StorageObjectPath)> {
        let (root, path, _) = self.resolve_with_revision(name, relative)?;
        Ok((root, path))
    }

    /// Resolves a safe relative object path and its root generation atomically.
    pub fn resolve_with_revision(
        &self,
        name: &str,
        relative: &str,
    ) -> Result<(StorageLocation, StorageObjectPath, u64)> {
        if !registry_paths::safe_relative(relative) {
            return Err(VeinError::invalid_input("connection path must be a safe relative path"));
        }
        let state = self.state.read()
            .map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        let entry = state.connections.get(name)
            .ok_or_else(|| VeinError::not_found(format!("storage connection '{name}' was not found")))?;
        Ok((entry.info.root.clone(), StorageObjectPath::new(relative), state.revision))
    }

    pub(super) fn managed(&self, name: &str) -> Result<Option<ManagedConnection>> {
        Ok(self.state.read()
            .map_err(|_| VeinError::internal("connection registry lock poisoned"))?
            .connections.get(name).cloned())
    }

    pub(super) fn open_managed(
        &self,
        location: &StorageLocation,
        connection: ManagedConnection,
        options: &[(String, String)],
    ) -> Result<Arc<dyn ReadStorage>> {
        let state = self.state.read().map_err(|_| VeinError::internal("connection registry lock poisoned"))?;
        let current = state.connections.get(&connection.info.name).ok_or_else(|| VeinError::not_found(format!("storage connection '{}' was not found", connection.info.name)))?;
        let scope = registry_paths::scope_from_location(&current.info.root, location)?;
        let mut merged = resolve_options(&current.options, &state.secrets)?;
        let revision = state.revision;
        for (key, value) in options {
            if let Some((_, configured)) = merged.iter_mut().find(|(prior, _)| prior.eq_ignore_ascii_case(key)) {
                *configured = value.clone();
            } else {
                merged.push((key.clone(), value.clone()));
            }
        }
        let storage = self.base.open_with_options(location, None, &merged)?;
        Ok(Arc::new(ScopedReadStorage::new(
            storage,
            scope,
            Some(revision),
        )))
    }
}

fn resolve_options(options: &[(String, ProviderOptionValue)], secrets: &HashMap<String, String>) -> Result<Vec<(String, String)>> {
    options.iter().map(|(key, value)| {
        let resolved = match value {
            ProviderOptionValue::Literal(value) => value.clone(),
            ProviderOptionValue::SecretRef(name) => secrets.get(name).cloned().ok_or_else(|| VeinError::not_found(format!("secret '{name}' was not found")))?,
        };
        Ok((key.clone(), resolved))
    }).collect()
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
