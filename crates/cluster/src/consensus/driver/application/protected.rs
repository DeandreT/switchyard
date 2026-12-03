//! Non-serving three-voter fixture using the retained TCP and Raft owners.

use std::{
    array,
    path::Path,
    sync::{Arc, Mutex},
};

use domain::{
    CommandKind, DurableProposal, DurableProposalAuthority, EntityPath, NamespaceName,
    index_encoding::{FixtureError, IndexSecret, LocalApplicationIndex},
};
use raft::eraftpb::Entry;
use sha2::{Digest, Sha256};
use storage::encryption::{FixtureStore, WrappingKey, WrappingOperations};
use tokio::net::TcpListener;

use super::{
    ApplicationError, ApplicationHandle, ApplicationLimits, ApplicationOwner, ConsensusDriver,
    DriverError, DriverOptions, Hub, Policy, original,
    projection::Projection,
    validation::{self, Validated},
};
use crate::{
    consensus::{ConsensusIdentity, RetainedLogLimits},
    protected_application::{canonical_queue_original, supports_queue_create_or_send},
    protected_peer::Claim,
    transport::{TransportError, TransportReport, protected::admit_group},
};

pub use crate::transport::protected::GroupKeys;

/// One exclusive directory and the independently injected fixture keys for it.
pub struct VoterStore<'a> {
    pub path: &'a Path,
    pub wrapping: &'a WrappingKey,
    pub index: Arc<IndexSecret>,
}

/// One exclusive directory, its authorized wrapping version and operations,
/// and its separate index secret. The group never receives a wrapping key.
pub struct ProviderVoterStore<'a> {
    pub path: &'a Path,
    pub wrapping_version: u64,
    pub wrapping: &'a (dyn WrappingOperations + Sync),
    pub index: Arc<IndexSecret>,
}

impl<'a> From<VoterStore<'a>> for ProviderVoterStore<'a> {
    fn from(store: VoterStore<'a>) -> Self {
        Self {
            path: store.path,
            wrapping_version: store.wrapping.version(),
            wrapping: store.wrapping,
            index: store.index,
        }
    }
}

/// No primary, raw driver, or unprotected reopen capability escapes.
pub struct ProtectedRaftPeer(ApplicationOwner);

impl ProtectedRaftPeer {
    pub async fn run(&mut self) -> TransportReport {
        self.0.run().await
    }

    pub async fn finish(&mut self) -> TransportReport {
        self.0.finish().await
    }

    pub fn error(&self) -> Option<&DriverError> {
        self.0.error()
    }
}

/// Bind all configured loopback endpoints, verify each exclusive store, then
/// authenticate the complete voter set over those listeners. No live driver or
/// proposal handle is constructed until all six exchanges succeed.
///
/// Each returned owner must be run and finished by the fixture. Drive elections
/// and heartbeats explicitly through `ApplicationHandle::campaign` and `tick`.
/// Reopen by dropping all finished owners and binding the same group with
/// `fresh = false`; this recovers the physical Fjall directories again.
pub async fn bind_group(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [VoterStore<'_>; 3],
    keys: GroupKeys,
    fresh: bool,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    bind_group_with_provider(identity, entity, stores.map(Into::into), keys, fresh).await
}

/// Like [`bind_group`], with externally owned local wrapping operations.
/// On reopen, all three inventories and logical images must pass read-only
/// validation and peer admission before any new writer epoch or replay.
pub async fn bind_group_with_provider(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [ProviderVoterStore<'_>; 3],
    keys: GroupKeys,
    fresh: bool,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    let options = options();
    let limits = ApplicationLimits::default();
    limits.validate(&options)?;
    let voters = identity.voters();
    for voter in voters {
        if !voter.endpoint.ip().is_loopback() {
            return Err(TransportError::Identity.into());
        }
        options.validate(&identity, voter.id)?;
    }
    let listeners = [
        TcpListener::bind(voters[0].endpoint)
            .await
            .map_err(TransportError::from)?,
        TcpListener::bind(voters[1].endpoint)
            .await
            .map_err(TransportError::from)?,
        TcpListener::bind(voters[2].endpoint)
            .await
            .map_err(TransportError::from)?,
    ];
    let mut prepared = Vec::with_capacity(3);
    for (voter, input) in voters.iter().zip(stores) {
        prepared.push(Prepared::open(
            &identity, &entity, voter.id, input, &options, limits, fresh,
        )?);
    }
    let claims = array::from_fn(|i| prepared[i].claim);
    let listeners = admit_group(
        &identity,
        listeners,
        claims,
        keys,
        options.transport.io_timeout,
    )
    .await?;
    let mut peers = Vec::with_capacity(3);
    for (opened, listener) in prepared.into_iter().zip(listeners) {
        let Prepared {
            validated,
            physical,
            wrapping,
            wrapping_version,
            claim,
        } = opened;
        if !fresh {
            physical
                .lock()
                .map_err(|_| storage::StorageError::LockPoisoned)?
                .start_epoch_with_provider(wrapping_version, wrapping)
                .map_err(FixtureError::from)
                .map_err(ApplicationError::from)?;
        }
        let shared = original::Shared::new(original::Pool::new(
            limits.max_originals,
            limits.original_bytes,
        ));
        let (store, mut projection) = Projection::new(validated, shared.clone())?;
        projection.protected_entity = Some(entity.clone());
        projection.recover(&store)?;
        let hub = projection.hub.clone();
        let (driver, driver_handle) = ConsensusDriver::bind_protected(
            identity.clone(),
            claim.voter,
            options.clone(),
            listener,
            store,
            Policy::Committed(Box::new(projection)),
        )
        .await?;
        let handle = ApplicationHandle {
            driver: driver_handle,
            shared,
            limits,
        };
        let peer = ProtectedRaftPeer(ApplicationOwner {
            driver,
            hub,
            handle: handle.clone(),
            identity: identity.clone(),
            local: claim.voter,
            options: options.clone(),
        });
        peers.push((peer, handle));
    }
    let mut peers = peers.into_iter();
    Ok(array::from_fn(|_| {
        peers.next().expect("three protected owners")
    }))
}

fn options() -> DriverOptions {
    DriverOptions {
        // No compaction: the total protected log bounds all projected data.
        // Allow three copies of up to 4 MiB and 48 * 256 KiB of per-original
        // projection overhead inside the fixture's 32 MiB/4096-row envelope.
        retained: RetainedLogLimits {
            max_entries: 48,
            max_bytes: 4 * 1024 * 1024,
        },
        tick_interval: None,
        ..DriverOptions::default()
    }
}

struct Prepared<'a> {
    validated: Validated,
    physical: Arc<Mutex<FixtureStore>>,
    wrapping: &'a (dyn WrappingOperations + Sync),
    wrapping_version: u64,
    claim: Claim,
}

impl<'a> Prepared<'a> {
    fn open(
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        local: u64,
        input: ProviderVoterStore<'a>,
        options: &DriverOptions,
        limits: ApplicationLimits,
        fresh: bool,
    ) -> Result<Self, ApplicationError> {
        let group = identity.fingerprint();
        let authority =
            LocalApplicationIndex::new(identity.namespace().clone(), entity.clone(), input.index)?;
        let scope = authority
            .scope(scope_id(&group, local))
            .map_err(FixtureError::from)?;
        let physical = if fresh {
            FixtureStore::create_fjall_with_provider(
                input.path,
                scope,
                input.wrapping_version,
                input.wrapping,
            )
        } else {
            FixtureStore::recover_fjall_with_provider(
                input.path,
                scope,
                input.wrapping_version,
                input.wrapping,
                |key| authority.address(key),
            )
        }
        .map_err(FixtureError::from)?;
        let physical = Arc::new(Mutex::new(physical));
        let index = authority.attach(physical.clone(), fresh)?;
        let (profile, epoch) = index.local_peer_profile(&group)?;
        let hub = Hub::protected(index, limits);
        let validated = validation::open(&hub, identity.clone(), local, options.retained, fresh)?;
        let store = validated.store();
        let claim = Claim {
            group: store.identity().fingerprint(),
            voter: store.local_id(),
            profile,
            epoch,
        };
        for r in 1..=store.last_index()? {
            check_entries(identity.namespace(), entity, &store.read_entries(r, 1)?)?;
        }
        Ok(Self {
            validated,
            physical,
            wrapping: input.wrapping,
            wrapping_version: input.wrapping_version,
            claim,
        })
    }
}

fn scope_id(group: &[u8; 32], local: u64) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"switchyard retained protected raft fixture v1\0");
    hash.update(group);
    hash.update(local.to_be_bytes());
    hash.finalize().into()
}

pub(super) fn checked_original(
    namespace: &NamespaceName,
    entity: &EntityPath,
    data: &[u8],
) -> Result<DurableProposal, ApplicationError> {
    let original = canonical_queue_original(data).map_err(|_| ApplicationError::InvalidProposal)?;
    let command = original.command();
    if &command.namespace != namespace || &command.entity != entity {
        return Err(ApplicationError::InvalidProposal);
    }
    let named_hold = matches!(
        command.kind,
        CommandKind::AcceptSession {
            session_id: Some(_),
            ..
        } | CommandKind::ReleaseSession { .. }
    ) && matches!(original.authority(), DurableProposalAuthority::Bound(_));
    if supports_queue_create_or_send(&command.kind)
        || named_hold
        || domain::index_encoding::OrdinaryQueueOriginal::classify(&original).is_some()
    {
        Ok(original)
    } else {
        Err(ApplicationError::InvalidProposal)
    }
}

pub(super) fn check_entries(
    namespace: &NamespaceName,
    entity: &EntityPath,
    entries: &[Entry],
) -> Result<(), ApplicationError> {
    for entry in entries {
        if !entry.data.is_empty() {
            checked_original(namespace, entity, &entry.data)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
