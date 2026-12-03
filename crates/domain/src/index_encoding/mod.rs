//! Opt-in, non-serving protected queue index fixture. The adapter is private:
//! only the selected domain consumers can observe its token order.

mod codec;
mod composition;
mod store;

use std::{path::Path, sync::Arc};

use storage::encryption::{Error, FixtureStore, WrappingKey};
use thiserror::Error;

use crate::{
    CommandKind, DurableProposal, EntityPath, IndexedApplyError, IndexedApplyOutcome,
    IndexedWriter, NamespaceName, StateMachine,
};
use codec::CHECK;
pub use codec::IndexSecret;
pub use composition::{
    LocalApplicationIndex, LocalLogView, LogFamily, admits_ordinary_delivery,
    ordinary_delivery_binding,
};
use store::{Authority, IndexStore};

#[derive(Debug, Error)]
pub enum FixtureError {
    #[error(transparent)]
    Envelope(#[from] Error),
    #[error(transparent)]
    Indexed(#[from] IndexedApplyError),
    #[error("protected index fixture does not support this command or authority")]
    Unsupported,
}

/// One fresh, fixed-generation queue. Only the selected index consumers are
/// admitted. There is no generic StateStore or log owner escape, and no
/// index-secret rotation.
pub struct ProtectedIndexFixture {
    view: IndexStore,
    writer: IndexedWriter<IndexStore>,
}

impl ProtectedIndexFixture {
    pub fn memory(
        namespace: NamespaceName,
        entity: EntityPath,
        store_id: [u8; 32],
        wrapping: &WrappingKey,
        index: Arc<IndexSecret>,
    ) -> Result<Self, FixtureError> {
        let authority = Authority::new(namespace, entity, index)?;
        let scope = authority.scope(store_id)?;
        Self::bootstrap(authority, FixtureStore::memory(scope, wrapping)?)
    }

    pub fn create_fjall(
        path: &Path,
        namespace: NamespaceName,
        entity: EntityPath,
        store_id: [u8; 32],
        wrapping: &WrappingKey,
        index: Arc<IndexSecret>,
    ) -> Result<Self, FixtureError> {
        let authority = Authority::new(namespace, entity, index)?;
        let scope = authority.scope(store_id)?;
        Self::bootstrap(
            authority,
            FixtureStore::create_fjall(path, scope, wrapping)?,
        )
    }

    fn bootstrap(authority: Authority, storage: FixtureStore) -> Result<Self, FixtureError> {
        Self::bootstrap_view(IndexStore::new(authority, storage))
    }

    fn bootstrap_view(view: IndexStore) -> Result<Self, FixtureError> {
        view.with_store(|storage| {
            storage.apply(
                storage::WriteBatch::default().put(CHECK.to_vec(), view.authority.confirmation()),
                |key| view.authority.address(key),
            )
        })?;
        Self::open(view)
    }

    pub fn recover_fjall(
        path: &Path,
        namespace: NamespaceName,
        entity: EntityPath,
        store_id: [u8; 32],
        wrapping: &WrappingKey,
        index: Option<Arc<IndexSecret>>,
    ) -> Result<Self, FixtureError> {
        let authority = Authority::new(namespace, entity, index.ok_or(Error::KeyUnavailable)?)?;
        let storage =
            FixtureStore::recover_fjall(path, authority.scope(store_id)?, Some(wrapping), |key| {
                authority.address(key)
            })?;
        let fixture = Self::recover_view(authority, storage)?;
        fixture
            .view
            .with_store(|store| store.start_epoch(wrapping))?;
        Ok(fixture)
    }

    fn recover_view(authority: Authority, storage: FixtureStore) -> Result<Self, FixtureError> {
        Self::validate_view(IndexStore::new(authority, storage))
    }

    fn validate_view(view: IndexStore) -> Result<Self, FixtureError> {
        view.validate_recovery()?;
        let fixture = Self::open(view)?;
        // An indexed bootstrap refusal or no-op can checkpoint before any
        // domain effects. Only a populated domain image requires a live owner.
        if fixture.view.has_domain_rows()? {
            let binding = StateMachine::new(fixture.view.clone())
                .bind_entity(
                    &fixture.view.authority.namespace,
                    &fixture.view.authority.entity,
                )
                .map_err(|_| Error::Corrupt)?;
            if binding.generation() != 1 || binding.kind() != crate::EntityBindingKind::Queue {
                return Err(Error::Corrupt.into());
            }
        }
        Ok(fixture)
    }

    fn open(view: IndexStore) -> Result<Self, FixtureError> {
        let writer = IndexedWriter::open(view.clone())?;
        Ok(Self { view, writer })
    }

    /// Apply an exact logical original through the normal indexed writer. The
    /// encrypted indexes do not change its applied-identity digest.
    pub fn apply(
        &mut self,
        ordinal: u64,
        original: &DurableProposal,
    ) -> Result<IndexedApplyOutcome, FixtureError> {
        self.check_original(original)?;
        Ok(self.writer.apply(ordinal, original)?)
    }

    pub fn check_original(&self, original: &DurableProposal) -> Result<(), FixtureError> {
        let command = original.command();
        if command.namespace != self.view.authority.namespace
            || command.entity != self.view.authority.entity
        {
            return Err(FixtureError::Unsupported);
        }
        match (self.view.authority.is_composed(), &command.kind) {
            (
                _,
                CommandKind::CreateQueue { .. }
                | CommandKind::Send {
                    scheduled_enqueue_at: None,
                    ..
                }
                | CommandKind::ExpireDuplicateHistory
                | CommandKind::AcceptSession { .. }
                | CommandKind::ReleaseSession { .. }
                | CommandKind::ExpireSessionLocks,
            )
            | (false, CommandKind::Receive { .. }) => Ok(()),
            (true, CommandKind::Receive { .. } | CommandKind::Complete { .. }) => {
                let binding =
                    ordinary_delivery_binding(original).ok_or(FixtureError::Unsupported)?;
                if admits_ordinary_delivery(&StateMachine::new(self.view.clone()), binding)
                    .map_err(Error::from)?
                {
                    Ok(())
                } else {
                    Err(FixtureError::Unsupported)
                }
            }
            _ => Err(FixtureError::Unsupported),
        }
    }

    pub fn applied_index(&self) -> Result<u64, FixtureError> {
        Ok(self.writer.applied_index()?)
    }
}

#[cfg(test)]
mod tests;
