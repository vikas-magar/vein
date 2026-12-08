use std::collections::HashMap;
use std::sync::Arc;

use error::{Result, VeinError};
use opendal::Operator;

use super::OpenDalReadStorage;
use crate::{ReadStorage, ReadStorageFactory, StorageLocation};

/// Selects an OpenDAL service implementation for a storage location.
pub struct OpenDalReadStorageProviderFactory {
    providers: Vec<Arc<dyn OpenDalServiceProvider>>,
    connections: HashMap<String, Vec<Arc<dyn OpenDalServiceProvider>>>,
}

impl OpenDalReadStorageProviderFactory {
    /// Creates a read factory from providers in priority order.
    pub fn new(providers: Vec<Arc<dyn OpenDalServiceProvider>>) -> Self {
        Self {
            providers,
            connections: HashMap::new(),
        }
    }

    /// Registers a named, replaceable provider set for query-level selection.
    pub fn with_connection(
        mut self,
        name: impl Into<String>,
        providers: Vec<Arc<dyn OpenDalServiceProvider>>,
    ) -> Self {
        self.connections.insert(name.into(), providers);
        self
    }

    fn open_from(
        providers: &[Arc<dyn OpenDalServiceProvider>],
        location: &StorageLocation,
        options: &[(String, String)],
    ) -> Result<Arc<dyn ReadStorage>> {
        for provider in providers {
            if provider.supports(location) {
                let (identity_location, operator) =
                    provider.open_with_options(location, options)?;
                return Ok(Arc::new(OpenDalReadStorage::new(
                    identity_location,
                    operator,
                )));
            }
        }
        Err(VeinError::unsupported(
            format!("no OpenDAL provider supports storage location {location:?}"),
            None,
        ))
    }
}

impl ReadStorageFactory for OpenDalReadStorageProviderFactory {
    fn open(&self, location: &StorageLocation) -> Result<Arc<dyn ReadStorage>> {
        Self::open_from(&self.providers, location, &[])
    }

    fn open_with_connection(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
    ) -> Result<Arc<dyn ReadStorage>> {
        match connection {
            Some(name) => {
                let providers = self.connections.get(name).ok_or_else(|| {
                    VeinError::invalid_input(format!(
                        "storage connection '{name}' is not configured"
                    ))
                })?;
                Self::open_from(providers, location, &[])
            }
            None => self.open(location),
        }
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
        options: &[(String, String)],
    ) -> Result<Arc<dyn ReadStorage>> {
        let providers = match connection {
            Some(name) => self.connections.get(name).ok_or_else(|| {
                VeinError::invalid_input(format!("storage connection '{name}' is not configured"))
            })?,
            None => &self.providers,
        };
        Self::open_from(providers, location, options)
    }

    fn connection_names(&self) -> Vec<String> {
        let mut names = self.connections.keys().cloned().collect::<Vec<_>>();
        names.sort();
        names
    }
}

/// Builds a configured OpenDAL operator for a Vein storage location.
pub trait OpenDalServiceProvider: Send + Sync {
    /// Returns whether this provider can resolve `location`.
    fn supports(&self, location: &StorageLocation) -> bool;

    /// Returns the identity location and configured operator for `location`.
    fn open(&self, location: &StorageLocation) -> Result<(StorageLocation, Operator)>;

    /// Applies provider-specific, non-secret query options before opening.
    fn open_with_options(
        &self,
        location: &StorageLocation,
        options: &[(String, String)],
    ) -> Result<(StorageLocation, Operator)> {
        if !options.is_empty() {
            return Err(VeinError::unsupported(
                "OpenDAL provider does not accept query-level options",
                None,
            ));
        }
        self.open(location)
    }
}
