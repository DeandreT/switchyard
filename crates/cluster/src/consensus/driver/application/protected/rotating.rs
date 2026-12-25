//! The separate rotating retained profile uses the same application owner
//! and listeners. A stopped voter can rewrite ciphertext without a live driver.

use storage::encryption::{FixtureKeyOperations, RewritePage, RotationOperations};

use super::*;

/// The authorized active version and local registry for one rotating voter.
/// A reopen checks this version against the authenticated on-disk control.
pub struct RotatingVoterStore<'a> {
    pub path: &'a Path,
    pub active: u64,
    pub keys: &'a (dyn FixtureKeyProvider + Sync),
    pub index: Arc<IndexSecret>,
}

/// One retained rotating directory, authorized active version and operations.
pub struct RotatingProviderVoterStore<'a> {
    pub path: &'a Path,
    pub active: u64,
    pub operations: &'a (dyn RotationOperations + Sync),
    pub index: Arc<IndexSecret>,
}

pub(super) struct RotatingWrapping<'a> {
    pub(super) active: u64,
    provider: RotationProvider<'a>,
}

enum RotationProvider<'a> {
    Local(FixtureKeyOperations<'a, dyn FixtureKeyProvider + Sync + 'a>),
    Injected(&'a (dyn RotationOperations + Sync)),
}

impl RotatingWrapping<'_> {
    pub(super) fn operations(&self) -> &dyn RotationOperations {
        match &self.provider {
            RotationProvider::Local(adapter) => adapter,
            RotationProvider::Injected(operations) => *operations,
        }
    }
}

impl<'a> From<RotatingVoterStore<'a>> for StoreInput<'a> {
    fn from(input: RotatingVoterStore<'a>) -> Self {
        Self {
            path: input.path,
            index: input.index,
            wrapping: StoreWrapping::Rotating(RotatingWrapping {
                active: input.active,
                provider: RotationProvider::Local(FixtureKeyOperations(input.keys)),
            }),
        }
    }
}

impl<'a> From<RotatingProviderVoterStore<'a>> for StoreInput<'a> {
    fn from(input: RotatingProviderVoterStore<'a>) -> Self {
        Self {
            path: input.path,
            index: input.index,
            wrapping: StoreWrapping::Rotating(RotatingWrapping {
                active: input.active,
                provider: RotationProvider::Injected(input.operations),
            }),
        }
    }
}

fn check_bootstrap_versions([first, second, third]: [u64; 3]) -> Result<(), DriverError> {
    if first != second || first != third {
        return Err(TransportError::ProtectedPeer.into());
    }
    Ok(())
}

/// Bootstrap three empty voter stores through operations only. Creation is
/// per directory: a later failure can leave earlier stores initialized.
pub async fn create_rotating_group_with_provider(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [RotatingProviderVoterStore<'_>; 3],
    keys: GroupKeys,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    check_bootstrap_versions(stores.each_ref().map(|store| store.active))?;
    bind(
        identity,
        entity,
        stores.map(Into::into),
        keys,
        true,
        StoreProfile::Rotating,
        &mut ReopenEvidence::default(),
    )
    .await
}

/// Reopen the existing rotating fixture through operations only. The group
/// authenticates all voters before staging new writer epochs, and publishes
/// none if any voter cannot prepare its epoch.
pub async fn reopen_rotating_group_with_provider(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [RotatingProviderVoterStore<'_>; 3],
    keys: GroupKeys,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    observe_rotating_reopen(
        identity,
        entity,
        stores,
        keys,
        &mut ReopenEvidence::default(),
    )
    .await
}

/// Record this attempt's last stage alongside the unchanged owner result.
/// Publishing can fail after one or more durable per-directory changes.
pub async fn observe_rotating_reopen(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [RotatingProviderVoterStore<'_>; 3],
    keys: GroupKeys,
    evidence: &mut ReopenEvidence,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    bind(
        identity,
        entity,
        stores.map(Into::into),
        keys,
        false,
        StoreProfile::Rotating,
        evidence,
    )
    .await
}

/// Open the rotating loopback profile. `fresh` bootstraps empty stores only.
/// On reopen, retained images and keys validate read-only, then all three
/// peers authenticate matching index epochs and persisted active wrapping
/// versions before any activation.
pub async fn bind_rotating_group(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [RotatingVoterStore<'_>; 3],
    keys: GroupKeys,
    fresh: bool,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    if fresh {
        check_bootstrap_versions(stores.each_ref().map(|store| store.active))?;
    }
    bind(
        identity,
        entity,
        stores.map(Into::into),
        keys,
        fresh,
        StoreProfile::Rotating,
        &mut ReopenEvidence::default(),
    )
    .await
}

/// Maintenance capability for one voter of a fully stopped group. Holds
/// exclusive ownership of all three Fjall stores until maintenance ends.
pub struct StoppedRotatingVoter<'a> {
    storage: Arc<Mutex<FixtureStore>>,
    authority: LocalApplicationIndex,
    wrapping: RotatingWrapping<'a>,
    _other_voters: Vec<Arc<Mutex<FixtureStore>>>,
}

impl<'a> StoppedRotatingVoter<'a> {
    pub fn reopen(
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        local: u64,
        stores: [RotatingVoterStore<'a>; 3],
    ) -> Result<Self, ApplicationError> {
        Self::open(identity, entity, local, stores.map(Into::into))
    }

    /// Validate all stopped voters and activate only the selected voter.
    /// Each voter supplies its own current version during a rolling cutover.
    pub fn reopen_with_provider(
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        local: u64,
        stores: [RotatingProviderVoterStore<'a>; 3],
    ) -> Result<Self, ApplicationError> {
        Self::open(identity, entity, local, stores.map(Into::into))
    }

    fn open(
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        local: u64,
        stores: [StoreInput<'a>; 3],
    ) -> Result<Self, ApplicationError> {
        let voters = identity.voters();
        let selected = voters.iter().position(|voter| voter.id == local).ok_or(
            crate::consensus::ConsensusError::Identity("local ID is not a configured voter"),
        )?;
        let authority = LocalApplicationIndex::new(
            identity.namespace().clone(),
            entity.clone(),
            stores[selected].index.clone(),
        )?;
        let mut prepared = prepare_group(
            identity,
            entity,
            stores,
            &options(),
            ApplicationLimits::default(),
            false,
        )?;
        let target = prepared.remove(selected);
        let StoreWrapping::Rotating(wrapping) = target.wrapping else {
            return Err(ApplicationError::Corrupt("expected rotating store"));
        };
        let owner = Self {
            storage: target.physical,
            authority,
            wrapping,
            _other_voters: prepared.into_iter().map(|voter| voter.physical).collect(),
        };
        owner
            .storage
            .lock()
            .map_err(|_| storage::StorageError::LockPoisoned)?
            .prepare_rotation_activation(owner.wrapping.operations())
            .and_then(|activation| activation.publish())
            .map_err(FixtureError::from)?;
        Ok(owner)
    }

    pub fn rotate_to(&mut self, active: u64) -> Result<(), ApplicationError> {
        self.storage
            .lock()
            .map_err(|_| storage::StorageError::LockPoisoned)?
            .rotate_to_with_provider(self.wrapping.operations(), active)
            .map_err(FixtureError::from)?;
        Ok(())
    }

    /// Rewrite at most one bounded page. A resumed scan can start at `b""`;
    /// rows already on the active version are authenticated and skipped.
    pub fn rewrite_page(&mut self, cursor: &[u8]) -> Result<RewritePage, ApplicationError> {
        Ok(self
            .storage
            .lock()
            .map_err(|_| storage::StorageError::LockPoisoned)?
            .rewrite_page(cursor, |address| self.authority.address(address))
            .map_err(FixtureError::from)?)
    }

    /// Remove obsolete inventory from this voter only. Live rows and pinned
    /// images must release the version first. Provider keys are unaffected.
    pub fn retire_fixture_version(&mut self, version: u64) -> Result<(), ApplicationError> {
        self.storage
            .lock()
            .map_err(|_| storage::StorageError::LockPoisoned)?
            .retire_fixture_version(version)
            .map_err(FixtureError::from)?;
        Ok(())
    }
}
