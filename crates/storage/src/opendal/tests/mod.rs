#[cfg(feature = "opendal-fs")]
mod filesystem;

use std::sync::Arc;

use crate::{ReadStorage, ReadStorageFactory, StorageLocation, StorageObjectPath};
use super::OpenDalReadStorage;
use opendal::{Operator, services::Memory};
use super::{OpenDalReadStorageProviderFactory, OpenDalServiceProvider};
use error::{Result, VeinError};

struct FixedProvider {
    scheme: &'static str,
    operator: Operator,
}

impl OpenDalServiceProvider for FixedProvider {
    fn supports(&self, location: &StorageLocation) -> bool {
        matches!(location, StorageLocation::Uri(uri) if uri.starts_with(self.scheme))
    }

    fn open(&self, location: &StorageLocation) -> Result<(StorageLocation, Operator)> {
        if !self.supports(location) {
            return Err(VeinError::invalid_input("unexpected test location"));
        }
        Ok((location.clone(), self.operator.clone()))
    }
}

#[tokio::test]
async fn configured_operator_reuses_the_same_adapter_for_non_filesystem_storage() {
    let operator = Operator::new(Memory::default()).unwrap();
    operator.write("table/file", "0123456789").await.unwrap();
    let location = StorageLocation::uri("test://namespace");
    let adapter = OpenDalReadStorage::new(location.clone(), operator);
    let storage = adapter.open(&location).unwrap();
    let path = StorageObjectPath::new("table/file");
    assert_eq!(storage.read_range(&path, 3..7).await.unwrap().as_ref(), b"3456");
    assert_eq!(storage.stat(&path).await.unwrap().identity.location(), &location);
    assert_eq!(adapter.read_optional(&StorageObjectPath::new("missing")).await.unwrap(), None);
    assert!(adapter.open(&StorageLocation::uri("test://other")).is_err());
}

#[test]
fn named_connection_selects_its_provider_without_default_fallback() {
    let default = Arc::new(FixedProvider {
        scheme: "default://",
        operator: Operator::new(Memory::default()).unwrap(),
    });
    let named = Arc::new(FixedProvider {
        scheme: "named://",
        operator: Operator::new(Memory::default()).unwrap(),
    });
    let factory = OpenDalReadStorageProviderFactory::new(vec![default])
        .with_connection("analytics", vec![named]);
    let location = StorageLocation::uri("named://bucket/data");

    assert_eq!(factory.connection_names(), ["analytics"]);
    assert!(factory.open_with_connection(&location, Some("analytics")).is_ok());
    assert!(factory.open_with_connection(&location, Some("typo")).is_err());
    assert!(factory.open(&location).is_err());
}
