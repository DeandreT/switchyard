//! Isolated custody for fresh consensus stores. No StateStore, Clone, image
//! installation, raw handle or conversion into an unindexed writer is exposed.

use std::path::Path;

use crate::{FjallStore, Key, MemoryStore, StateStore, StorageError, Value, WriteBatch};

/// Trusted atomic backend contract, deliberately separate from StateStore.
///
/// Reads/scans are ordered and coherent with successful atomic batches. A durable
/// implementation must synchronously persist a whole batch before returning Ok.
/// Errors/panics may occur AFTER persistence; the higher owner must retire until
/// reopen. A custom implementation must exclude all external writers, raw clones
/// and topology mutators for the owner's entire lifetime. This trait cannot prove
/// that exclusion or durability. Memory is explicitly volatile.
pub trait ConsensusBackend: Send + Sync + 'static {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError>;
    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError>;
    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError>;
}

/// Volatile, uncloneable backend; moving it into a consensus owner leaves no
/// ordinary alias capable of unindexed domain writes.
///
/// ```compile_fail,E0599
/// let store = storage_core::ConsensusMemoryStore::default();
/// let alias = store.clone();
/// ```
/// ```compile_fail,E0277
/// fn ordinary<S: storage_core::StateStore>(_: S) {}
/// ordinary(storage_core::ConsensusMemoryStore::default());
/// ```
#[derive(Debug, Default)]
pub struct ConsensusMemoryStore {
    inner: MemoryStore,
}

/// Non-Clone owner of a format-4 directory, using Fjall's existing atomic SyncAll
/// batches and directory lock. No ordinary format-3 handle can be extracted.
///
/// ```compile_fail,E0599
/// let store = storage_core::ConsensusFjallStore::open("consensus").unwrap();
/// let alias = store.clone();
/// ```
#[derive(Debug)]
pub struct ConsensusFjallStore {
    inner: FjallStore,
}

impl ConsensusFjallStore {
    /// Create only in an absent/empty directory; existing databases require an
    /// exact meta/records inventory and sole format-4 marker. No auto-adoption or
    /// metadata repair. Native recovery IO is not a byte-identical-file promise.
    pub fn open(directory: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self {
            inner: FjallStore::open_consensus(directory.as_ref())?,
        })
    }

    /// Recover only an existing format-4 directory. This never creates a
    /// database or keyspace or stamps a marker; native recovery still uses IO.
    pub fn reopen(directory: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self {
            inner: FjallStore::recover_consensus(directory.as_ref())?,
        })
    }
}

macro_rules! backend {
    ($ty:ty) => {
        impl ConsensusBackend for $ty {
            fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
                self.inner.get(key)
            }
            fn scan_from(
                &self,
                prefix: &[u8],
                start: &[u8],
                limit: usize,
            ) -> Result<Vec<(Key, Value)>, StorageError> {
                if limit == 0 || limit > 64 {
                    return Err(StorageError::CorruptMetadata {
                        detail: "consensus scans require 1..=64 records".into(),
                    });
                }
                self.inner.scan_from(prefix, start, limit)
            }
            fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
                self.inner.apply(batch)
            }
        }
    };
}
backend!(ConsensusMemoryStore);
backend!(ConsensusFjallStore);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reopen_refuses_missing_empty_and_ordinary_directories() -> Result<(), StorageError> {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing");
        assert!(ConsensusFjallStore::reopen(&missing).is_err());
        assert!(!missing.exists());
        let empty = tempfile::tempdir().unwrap();
        assert!(ConsensusFjallStore::reopen(empty.path()).is_err());
        assert!(std::fs::read_dir(empty.path()).unwrap().next().is_none());
        let ordinary = tempfile::tempdir().unwrap();
        drop(FjallStore::open(ordinary.path())?);
        assert!(matches!(
            ConsensusFjallStore::reopen(ordinary.path()),
            Err(StorageError::UnsupportedStoreFormat {
                found: crate::ACTIVE_STORE_FORMAT,
                expected: crate::CONSENSUS_STORE_FORMAT,
            })
        ));
        Ok(())
    }

    #[test]
    fn native_legacy_image_and_snapshot_paths_explicitly_refuse_four() {
        let directory = tempfile::tempdir().unwrap();
        let store = ConsensusFjallStore::open(directory.path()).unwrap();
        // Only this private test can name the hidden ordinary inner handle.
        assert!(matches!(
            store.inner.snapshot_with_provenance(),
            Err(StorageError::UnsupportedStoreFormat {
                found: 4,
                expected: 3
            })
        ));
        let mut image = crate::OfflineImageOwner::new(store.inner);
        assert!(matches!(
            image.snapshot(),
            Err(crate::ImageInstallError::Storage(
                StorageError::UnsupportedStoreFormat {
                    found: 4,
                    expected: 3
                }
            ))
        ));
        let incoming = crate::StoreSnapshot::default();
        assert!(
            image
                .inspect(
                    &incoming,
                    crate::ImageInstallLimits {
                        max_records: 8,
                        max_key_bytes: 128,
                        max_value_bytes: 128,
                        max_mutations: 16,
                        max_mutation_bytes: 4096
                    }
                )
                .is_err()
        );
    }
}
