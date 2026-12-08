use std::sync::Arc;

use error::Result;

use super::ConnectionRegistry;
use super::{ReadStorage, ReadStorageFactory, StorageLocation};

impl ReadStorageFactory for ConnectionRegistry {
    fn open(&self, location: &StorageLocation) -> Result<Arc<dyn ReadStorage>> {
        self.base.open(location)
    }

    fn open_with_connection(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
    ) -> Result<Arc<dyn ReadStorage>> {
        let Some(name) = connection else { return self.base.open(location); };
        match self.managed(name)? {
            Some(entry) => self.open_managed(location, entry, &[]),
            None => self.base.open_with_connection(location, Some(name)),
        }
    }

    fn open_with_options(
        &self,
        location: &StorageLocation,
        connection: Option<&str>,
        options: &[(String, String)],
    ) -> Result<Arc<dyn ReadStorage>> {
        match connection {
            Some(name) => match self.managed(name)? {
                Some(entry) => self.open_managed(location, entry, options),
                None => self.base.open_with_options(location, Some(name), options),
            },
            None => self.base.open_with_options(location, None, options),
        }
    }

    fn connection_names(&self) -> Vec<String> {
        let mut names = self.base.connection_names();
        if let Ok(state) = self.state.read() {
            names.extend(state.connections.keys().cloned());
        }
        names.sort();
        names.dedup();
        names
    }

    fn connection_revision(&self, connection: Option<&str>) -> Option<u64> {
        let Some(name) = connection else { return Some(0); };
        match self.state.read() {
            Ok(state) if state.connections.contains_key(name) => Some(state.revision),
            Ok(_) => self.base.connection_revision(Some(name)),
            Err(_) => None,
        }
    }
}
