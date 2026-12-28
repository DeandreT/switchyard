//! Storage custody for the isolated topic-accounting format.

use std::{ops::Deref, path::Path};

use crate::{FjallStore, Key, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

/// Read access to a format-5 directory. This boundary does not expose a
/// `StateStore`, ordinary writer, recovery adapter, or raw Fjall handle.
#[derive(Debug)]
pub struct TopicChargeFjallStore {
    inner: FjallStore,
}

/// Restricted write custody for an initially empty format-5 store.
///
/// ```compile_fail,E0599
/// let mut store = storage_core::TopicChargeFjallStore::open("topic-data").unwrap();
/// store.apply_accounting_batch(storage_core::WriteBatch::default()).unwrap();
/// ```
///
/// ```compile_fail,E0599
/// let _ = storage_core::TopicChargeFjallWriter::recover("topic-data", |_| {
///     Ok::<_, storage_core::StorageError>(())
/// });
/// ```
#[derive(Debug)]
pub struct TopicChargeFjallWriter(TopicChargeFjallStore);

impl TopicChargeFjallStore {
    /// Opens for inspection only. Absent directories get an empty format
    /// marker; existing directories are never upgraded or made writable.
    pub fn open(directory: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::inspect(FjallStore::open_topic_charge(directory.as_ref())?)
    }

    /// Read-only inspection of an already-held native handle, without giving
    /// the view any way to extract that handle or acquire write custody.
    pub fn inspect_owned_native(
        database: fjall::Database,
        directory: &Path,
    ) -> Result<Self, StorageError> {
        Self::inspect(FjallStore::from_topic_charge_native(database, directory)?)
    }

    fn inspect(inner: FjallStore) -> Result<Self, StorageError> {
        for tag in 0xF0..=0xF3 {
            if !inner.scan_keys(&[tag], 1)?.is_empty() {
                return Err(StorageError::CorruptMetadata {
                    detail: "topic accounting format refuses journal, indexed, consensus and protected index records".into(),
                });
            }
        }
        Ok(Self { inner })
    }

    /// Acquires the write capability for an empty format-5 directory. The
    /// directory lock remains held through the one key-only emptiness probe.
    pub fn create_writer(
        directory: impl AsRef<Path>,
    ) -> Result<Option<TopicChargeFjallWriter>, StorageError> {
        let store = Self::open(directory)?;
        if !store.inner.scan_keys(&[], 1)?.is_empty() {
            return Ok(None);
        }
        Ok(Some(TopicChargeFjallWriter(store)))
    }

    /// Captures the logical rows for inspection, without ordinary snapshot
    /// provenance. The dedicated domain owner must validate their meaning.
    pub fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.inner.snapshot()
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.inner.get(key)
    }

    pub fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        self.inner.scan_keys(prefix, limit)
    }

    pub fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.inner.scan_from(prefix, start, limit)
    }
}

impl Deref for TopicChargeFjallWriter {
    type Target = TopicChargeFjallStore;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl TopicChargeFjallWriter {
    /// Commits the explicit owner's fully validated domain and ledger batch.
    /// The caller owns validation of both, and retires on an ambiguous write.
    pub fn apply_accounting_batch(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        Self::check_accounting_batch(&batch)?;
        self.0.inner.apply(batch)
    }

    /// Checks the allowed physical tag range for a standalone accounting batch.
    pub fn check_accounting_batch(batch: &WriteBatch) -> Result<(), StorageError> {
        for mutation in batch.mutations() {
            let key = match mutation {
                crate::Mutation::Put { key, .. } | crate::Mutation::Delete { key } => key,
            };
            if matches!(key.first(), Some(0x00..=0x11 | 0x14..=0x16)) {
                continue;
            }
            return Err(StorageError::CorruptMetadata {
                detail: "record is outside the topic accounting writer format".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ACTIVE_STORE_FORMAT, CONSENSUS_STORE_FORMAT, ConsensusFjallStore, TOPIC_CHARGE_STORE_FORMAT,
    };

    #[test]
    fn populated_format_five_reopens_only_for_inspection() {
        let directory = tempfile::tempdir().unwrap();
        let mut writer = TopicChargeFjallStore::create_writer(directory.path())
            .unwrap()
            .expect("empty store is writable");
        let primary = vec![0x03, 0];
        let charge = vec![0x16, 0];
        writer
            .apply_accounting_batch(
                WriteBatch::default()
                    .put(primary.clone(), vec![1])
                    .put(charge, vec![2]),
            )
            .unwrap();
        let before = writer.snapshot().unwrap();
        assert!(
            writer
                .apply_accounting_batch(
                    WriteBatch::default()
                        .delete(primary.clone())
                        .put(vec![0xF1], vec![3]),
                )
                .is_err()
        );
        assert_eq!(writer.snapshot().unwrap(), before);
        drop(writer);

        assert!(
            TopicChargeFjallStore::create_writer(directory.path())
                .unwrap()
                .is_none()
        );
        let inspector = TopicChargeFjallStore::open(directory.path()).unwrap();
        assert_eq!(inspector.get(&primary).unwrap(), Some(vec![1]));
        assert_eq!(inspector.snapshot().unwrap(), before);
    }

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
