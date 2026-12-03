use std::sync::MutexGuard;

use storage::encryption::{FixtureKeyProvider, RewritePage};

use super::*;

/// Exclusive offline rotating application owner. It does not expose a peer
/// claim, raw store, or the export and retirement operations of the envelope.
pub struct RotatingProtectedApplication {
    owner: ProtectedApplication,
    storage: Arc<Mutex<FixtureStore>>,
    authority: LocalApplicationIndex,
}

impl RotatingProtectedApplication {
    pub fn create(
        path: &Path,
        identity: ConsensusIdentity,
        local: u64,
        entity: EntityPath,
        keys: &impl FixtureKeyProvider,
        active: u64,
        index_key: Arc<IndexSecret>,
    ) -> Result<Self, ApplicationError> {
        let store_id = scope_id(&identity, local)?;
        let authority = LocalApplicationIndex::new(
            identity.namespace().clone(),
            entity.clone(),
            index_key.clone(),
        )?;
        let scope = authority.scope(store_id).map_err(FixtureError::from)?;
        let storage = FixtureStore::create_rotating_fjall(path, scope, keys, active)
            .map_err(FixtureError::from)?;
        let storage = Arc::new(Mutex::new(storage));
        let index = LocalApplicationIndex::new(identity.namespace().clone(), entity, index_key)?;
        let owner = ProtectedApplication::bootstrap(index, storage.clone(), identity, local)?;
        Ok(Self {
            owner,
            storage,
            authority,
        })
    }

    pub fn reopen(
        path: &Path,
        identity: ConsensusIdentity,
        local: u64,
        entity: EntityPath,
        keys: &impl FixtureKeyProvider,
        index_key: Arc<IndexSecret>,
    ) -> Result<Self, ApplicationError> {
        let store_id = scope_id(&identity, local)?;
        let authority = LocalApplicationIndex::new(
            identity.namespace().clone(),
            entity.clone(),
            index_key.clone(),
        )?;
        let scope = authority.scope(store_id).map_err(FixtureError::from)?;
        let storage = FixtureStore::recover_rotating_fjall(path, scope, keys, |address| {
            authority.address(address)
        })
        .map_err(FixtureError::from)?;
        let storage = Arc::new(Mutex::new(storage));
        let index = LocalApplicationIndex::new(identity.namespace().clone(), entity, index_key)?;
        let owner = ProtectedApplication::recover(index, storage.clone(), identity, local)?;
        let recovered = Self {
            owner,
            storage,
            authority,
        };
        recovered
            .store()?
            .activate_rotation(keys)
            .map_err(FixtureError::from)?;
        Ok(recovered)
    }

    pub fn progress(&self) -> Result<Progress, ApplicationError> {
        self.owner.progress()
    }

    pub fn persist_local_original(
        &mut self,
        bytes: &[u8],
        context: &[u8],
    ) -> Result<u64, ApplicationError> {
        self.owner.persist_local_original(bytes, context)
    }

    pub fn apply_next(&mut self) -> Result<Option<IndexedApplyOutcome>, ApplicationError> {
        self.owner.apply_next()
    }

    pub fn rotate_to(
        &mut self,
        keys: &impl FixtureKeyProvider,
        active: u64,
    ) -> Result<(), ApplicationError> {
        Ok(self
            .store()?
            .rotate_to(keys, active)
            .map_err(FixtureError::from)?)
    }

    /// Rewrite one bounded physical page. After reopen, pass an empty cursor
    /// to restart the scan; rows on the active wrapping version are skipped.
    pub fn rewrite_page(&mut self, cursor: &[u8]) -> Result<RewritePage, ApplicationError> {
        Ok(self
            .store()?
            .rewrite_page(cursor, |address| self.authority.address(address))
            .map_err(FixtureError::from)?)
    }

    fn store(&self) -> Result<MutexGuard<'_, FixtureStore>, ApplicationError> {
        self.owner.require_usable()?;
        Ok(self
            .storage
            .lock()
            .map_err(|_| StorageError::LockPoisoned)?)
    }
}

#[cfg(test)]
mod tests;
