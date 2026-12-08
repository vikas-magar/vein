//! Typed, object-safe contracts for reading storage objects.

mod contracts;
mod identity;
mod location;
mod metadata;
mod registry;
mod scoped;

#[cfg(test)]
mod tests;

pub use contracts::{ReadStorage, ReadStorageFactory};
pub use identity::StorageObjectIdentity;
pub use location::{StorageLocation, StorageObjectPath};
pub use metadata::{StorageFileMetadata, StorageObjectVersion, StorageTimestamp};
pub use registry::{
    CONNECTION_REVISION_OPTION, CONNECTION_REVISION_PROPERTY, ConnectionInfo, ConnectionRegistry,
    ProviderOptionValue,
};
