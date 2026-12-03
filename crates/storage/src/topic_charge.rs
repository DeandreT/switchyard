//! Storage custody for the isolated topic-accounting format.

use std::path::Path;

use crate::{FjallStore, StateStore, StorageError, StoreSnapshot};

/// Owns a fresh-only format-5 directory. This boundary does not expose a
/// `StateStore`, ordinary writer, recovery adapter, or mutable raw handle.
#[derive(Debug)]
pub struct TopicChargeFjallStore {
    inner: FjallStore,
}

impl TopicChargeFjallStore {
    /// Creates in an absent or empty directory. Reopen requires the exact
    /// format marker and the expected inventory; never upgrades another store.
    pub fn open(directory: impl AsRef<Path>) -> Result<Self, StorageError> {
        let inner = FjallStore::open_topic_charge(directory.as_ref())?;
        for tag in 0xF0..=0xF3 {
            if !inner.scan_keys(&[tag], 1)?.is_empty() {
                return Err(StorageError::CorruptMetadata {
                    detail: "topic accounting format refuses journal, indexed, consensus and protected index records".into(),
                });
            }
        }
        Ok(Self { inner })
    }

    /// Captures the logical rows for inspection, without ordinary snapshot
    /// provenance. The dedicated domain owner must validate their meaning.
    pub fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.inner.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ACTIVE_STORE_FORMAT, CONSENSUS_STORE_FORMAT, ConsensusFjallStore,
        TOPIC_CHARGE_STORE_FORMAT, WriteBatch,
    };

    #[test]
    fn format_five_reopens_without_adoption_by_ordinary_or_consensus_paths() {
        let directory = tempfile::tempdir().unwrap();
        let store = TopicChargeFjallStore::open(directory.path()).unwrap();
        // Format evidence only: no domain writer or valid ledger is implied.
        store
            .inner
            .apply(WriteBatch::default().put(vec![0x15], vec![4]))
            .unwrap();
        let before = store.snapshot().unwrap();
        assert!(matches!(
            store.inner.snapshot_with_provenance(),
            Err(StorageError::UnsupportedStoreFormat {
                found: TOPIC_CHARGE_STORE_FORMAT,
                expected: ACTIVE_STORE_FORMAT
            })
        ));
        drop(store);
        assert!(matches!(
            FjallStore::open(directory.path()),
            Err(StorageError::UnsupportedStoreFormat {
                found: TOPIC_CHARGE_STORE_FORMAT,
                expected: ACTIVE_STORE_FORMAT
            })
        ));
        assert!(matches!(
            ConsensusFjallStore::open(directory.path()),
            Err(StorageError::UnsupportedStoreFormat {
                found: TOPIC_CHARGE_STORE_FORMAT,
                expected: CONSENSUS_STORE_FORMAT
            })
        ));
        let reopened = TopicChargeFjallStore::open(directory.path()).unwrap();
        assert_eq!(reopened.snapshot().unwrap(), before);
    }

    #[test]
    fn format_five_does_not_stamp_an_existing_other_profile() {
        let directory = tempfile::tempdir().unwrap();
        drop(FjallStore::open(directory.path()).unwrap());
        assert!(matches!(
            TopicChargeFjallStore::open(directory.path()),
            Err(StorageError::UnsupportedStoreFormat {
                found: ACTIVE_STORE_FORMAT,
                expected: TOPIC_CHARGE_STORE_FORMAT
            })
        ));
        FjallStore::open(directory.path()).unwrap();

        let directory = tempfile::tempdir().unwrap();
        drop(ConsensusFjallStore::open(directory.path()).unwrap());
        assert!(matches!(
            TopicChargeFjallStore::open(directory.path()),
            Err(StorageError::UnsupportedStoreFormat {
                found: CONSENSUS_STORE_FORMAT,
                expected: TOPIC_CHARGE_STORE_FORMAT
            })
        ));
        ConsensusFjallStore::open(directory.path()).unwrap();
    }

    #[test]
    fn exact_marker_does_not_allow_wrapped_key_inventory() {
        use crate::durable::{PROTECTED_FIXTURE_KEY_PREFIX, recover_existing};

        let directory = tempfile::tempdir().unwrap();
        drop(TopicChargeFjallStore::open(directory.path()).unwrap());
        let (database, meta, records) = recover_existing(directory.path()).unwrap();
        meta.insert(PROTECTED_FIXTURE_KEY_PREFIX, b"wrapped".as_slice())
            .unwrap();
        database.persist(fjall::PersistMode::SyncAll).unwrap();
        drop((database, meta, records));
        assert!(matches!(
            TopicChargeFjallStore::open(directory.path()),
            Err(StorageError::CorruptMetadata { .. })
        ));
    }

    #[test]
    fn format_five_is_not_the_protected_application_marker() {
        use crate::durable::{FORMAT_VERSION_KEY, recover_existing};

        const PROTECTED_APPLICATION_MARKER: u32 = 0x5359_4505;
        let directory = tempfile::tempdir().unwrap();
        drop(FjallStore::open(directory.path()).unwrap());
        let (database, meta, records) = recover_existing(directory.path()).unwrap();
        meta.insert(
            FORMAT_VERSION_KEY,
            PROTECTED_APPLICATION_MARKER.to_be_bytes(),
        )
        .unwrap();
        database.persist(fjall::PersistMode::SyncAll).unwrap();
        drop((database, meta, records));
        assert!(matches!(
            TopicChargeFjallStore::open(directory.path()),
            Err(StorageError::UnsupportedStoreFormat {
                found: PROTECTED_APPLICATION_MARKER,
                expected: TOPIC_CHARGE_STORE_FORMAT
            })
        ));
    }

    #[test]
    fn format_five_refuses_external_owners() {
        for tag in 0xF0..=0xF3 {
            let directory = tempfile::tempdir().unwrap();
            let store = TopicChargeFjallStore::open(directory.path()).unwrap();
            store
                .inner
                .apply(WriteBatch::default().put(vec![tag], vec![8]))
                .unwrap();
            drop(store);
            assert!(matches!(
                TopicChargeFjallStore::open(directory.path()),
                Err(StorageError::CorruptMetadata { .. })
            ));
        }
    }
}
