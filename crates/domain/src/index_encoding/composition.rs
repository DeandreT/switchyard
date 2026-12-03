use std::{path::Path, sync::Arc};
use storage::encryption::{Error, FixtureStore, WrappingKey};
use storage::{Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

use crate::{EntityPath, IndexedWriter, NamespaceName, keys};

use super::{
    Authority, FixtureError, IndexSecret, IndexStore, ProtectedIndexFixture,
    store::{F0, F2},
};

#[derive(Clone, Copy)]
pub enum LogFamily {
    Journal,
    Consensus,
}

impl LogFamily {
    fn prefix(self) -> &'static [u8] {
        match self {
            Self::Journal => F0,
            Self::Consensus => F2,
        }
    }
}

/// A restricted local fixture capability. No domain writes, snapshot,
/// transport use, or access to the underlying protected store is exposed.
#[derive(Clone)]
pub struct LocalLogView {
    view: IndexStore,
    family: LogFamily,
    writable: bool,
}

impl LocalLogView {
    fn denied() -> StorageError {
        StorageError::Backend {
            operation: "protected log fixture",
            detail: "operation outside the local fixture capability".into(),
        }
    }
}

impl StateStore for LocalLogView {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        if !key.starts_with(self.family.prefix()) {
            return Err(Self::denied());
        }
        self.view.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        if !self.writable
            || batch.mutations().iter().any(|mutation| match mutation {
                Mutation::Put { key, .. } | Mutation::Delete { key } => {
                    !key.starts_with(self.family.prefix())
                }
            })
        {
            return Err(Self::denied());
        }
        self.view.apply(batch)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        let root = self.family.prefix();
        let prefix = if prefix.is_empty() { root } else { prefix };
        if !prefix.starts_with(root) {
            return Err(Self::denied());
        }
        self.view.scan_from(prefix, start, limit)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(Self::denied())
    }
}

impl ProtectedIndexFixture {
    pub fn create_local_application(
        path: &Path,
        namespace: NamespaceName,
        entity: EntityPath,
        store_id: [u8; 32],
        key: &WrappingKey,
        index: Arc<IndexSecret>,
    ) -> Result<Self, FixtureError> {
        let authority = Authority::new(namespace, entity, index)?.with_local_logs();
        let scope = authority.scope(store_id)?;
        Self::bootstrap(authority, FixtureStore::create_fjall(path, scope, key)?)
    }

    /// Opens read-only. The caller validates the logical journal and consensus
    /// frontiers before starting another writer epoch.
    pub fn recover_local_application(
        path: &Path,
        namespace: NamespaceName,
        entity: EntityPath,
        store_id: [u8; 32],
        key: &WrappingKey,
        index: Arc<IndexSecret>,
    ) -> Result<Self, FixtureError> {
        let authority = Authority::new(namespace, entity, index)?.with_local_logs();
        let storage =
            FixtureStore::recover_fjall(path, authority.scope(store_id)?, Some(key), |key| {
                authority.address(key)
            })?;
        Self::recover_view(authority, storage)
    }

    pub fn start_local_application(&mut self, key: &WrappingKey) -> Result<(), FixtureError> {
        self.view.with_store(|store| store.start_epoch(key))?;
        Ok(())
    }

    pub fn local_log_view(&self, family: LogFamily, writable: bool) -> LocalLogView {
        LocalLogView {
            view: self.view.clone(),
            family,
            writable,
        }
    }

    pub fn local_checkpoint(&self) -> Result<Option<[u8; 32]>, FixtureError> {
        if IndexedWriter::persisted_owner_version(&self.view)?.is_some_and(|version| version != 1) {
            return Err(Error::Corrupt.into());
        }
        Ok(self.writer.latest_applied_digest()?)
    }

    pub fn verify_local_original(
        &self,
        original: &crate::DurableProposal,
    ) -> Result<(), FixtureError> {
        Ok(self.writer.verify_latest_applied(original)?)
    }

    pub fn verify_local_state(&self) -> Result<Option<crate::Timestamp>, FixtureError> {
        let clock = self.view.with_store(|store| {
            let mut rows = Vec::new();
            self.view
                .authority
                .inspect_index_image(store, |key, value| {
                    if key[0] <= 0x11 {
                        rows.push((key, value));
                    }
                })?;
            rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            crate::legacy_content::validate_legacy_content(&rows).map_err(|_| Error::Corrupt)?;
            Ok(crate::snapshot_validation::validate_complete_state(&rows)
                .map_err(|_| Error::Corrupt)?
                .catalog()
                .clock())
        })?;
        Ok(clock)
    }

    pub fn local_ready_sequences(
        &self,
        session: &crate::SessionId,
    ) -> Result<Vec<crate::SequenceNumber>, FixtureError> {
        let prefix = keys::session_ready_prefix(
            &self.view.authority.namespace,
            &self.view.authority.entity,
            session,
        );
        self.view
            .scan_prefix(&prefix, 64)
            .map_err(Error::from)?
            .iter()
            .map(|(key, _)| keys::trailing_sequence(key).ok_or_else(|| Error::Corrupt.into()))
            .collect()
    }

    /// Ciphertext-only evidence for an owned, isolated fixture.
    pub fn local_physical_rows(&self) -> Result<Vec<(Key, Value)>, FixtureError> {
        Ok(self.view.with_store(|store| {
            store
                .scan_keys(b"", 4096)?
                .into_iter()
                .map(|key| {
                    let value = store.ciphertext(&key)?.ok_or(Error::Corrupt)?;
                    Ok((key, value))
                })
                .collect()
        })?)
    }
}
