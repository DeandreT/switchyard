//! The separate rotating retained profile uses the same application owner
//! and listeners. A stopped voter can rewrite ciphertext without a live driver.

use storage::encryption::RewritePage;

use super::*;

/// The authorized active version and local registry for one rotating voter.
/// A reopen checks this version against the authenticated on-disk control.
pub struct RotatingVoterStore<'a> {
    pub path: &'a Path,
    pub active: u64,
    pub keys: &'a (dyn FixtureKeyProvider + Sync),
    pub index: Arc<IndexSecret>,
}

pub(super) struct KeyRegistry<'a> {
    pub(super) active: u64,
    keys: &'a (dyn FixtureKeyProvider + Sync),
}

impl FixtureKeyProvider for KeyRegistry<'_> {
    fn key(&self, version: u64) -> Option<&WrappingKey> {
        self.keys.key(version)
    }
}

impl<'a> From<RotatingVoterStore<'a>> for StoreInput<'a> {
    fn from(input: RotatingVoterStore<'a>) -> Self {
        Self {
            path: input.path,
            index: input.index,
            wrapping: StoreWrapping::Rotating(KeyRegistry {
                active: input.active,
                keys: input.keys,
            }),
        }
    }
}

/// Open the rotating loopback profile. On reopen, retained images and keys
/// validate read-only, then all three peers authenticate matching index
/// epochs and persisted active wrapping versions before any activation.
pub async fn bind_rotating_group(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [RotatingVoterStore<'_>; 3],
    keys: GroupKeys,
    fresh: bool,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    if fresh && stores.iter().any(|store| store.active != stores[0].active) {
        return Err(TransportError::ProtectedPeer.into());
    }
    bind(
        identity,
        entity,
        stores.map(Into::into),
        keys,
        fresh,
        StoreProfile::Rotating,
    )
    .await
}

/// Maintenance capability for a single stopped voter. Fjall excludes a live
/// owner of the same directory. No proposal, peer, or application writer is
/// exposed; rotate and rewrite only while the fixture group is stopped.
pub struct StoppedRotatingVoter<'a> {
    storage: Arc<Mutex<FixtureStore>>,
    authority: LocalApplicationIndex,
    keys: KeyRegistry<'a>,
}

impl<'a> StoppedRotatingVoter<'a> {
    pub fn reopen(
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        local: u64,
        input: RotatingVoterStore<'a>,
    ) -> Result<Self, ApplicationError> {
        if !identity.contains(local) {
            return Err(crate::consensus::ConsensusError::Identity(
                "local ID is not a configured voter",
            )
            .into());
        }
        let authority = LocalApplicationIndex::new(
            identity.namespace().clone(),
            entity.clone(),
            input.index.clone(),
        )?;
        let prepared = Prepared::open(
            identity,
            entity,
            local,
            input,
            &options(),
            ApplicationLimits::default(),
            false,
        )?;
        let StoreWrapping::Rotating(keys) = prepared.wrapping else {
            return Err(ApplicationError::Corrupt("expected rotating store"));
        };
        let owner = Self {
            storage: prepared.physical,
            authority,
            keys,
        };
        owner
            .storage
            .lock()
            .map_err(|_| storage::StorageError::LockPoisoned)?
            .activate_rotation(&owner.keys)
            .map_err(FixtureError::from)?;
        Ok(owner)
    }

    pub fn rotate_to(&mut self, active: u64) -> Result<(), ApplicationError> {
        self.storage
            .lock()
            .map_err(|_| storage::StorageError::LockPoisoned)?
            .rotate_to(&self.keys, active)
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
}
