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
use storage::encryption::{FixtureKeyProvider, FixtureStore, WrappingKey, WrappingOperations};
use tokio::net::TcpListener;

use super::{
    ApplicationError, ApplicationHandle, ApplicationLimits, ApplicationOwner, ConsensusDriver,
    DriverError, DriverOptions, Hub, Policy, ReopenEvidence, ReopenStage, original,
    projection::Projection,
    validation::{self, Validated},
};
use crate::{
    consensus::{ConsensusIdentity, RetainedLogLimits},
    protected_application::{canonical_queue_original, supports_queue_create_or_send},
    protected_peer::Claim,
    transport::{
        TransportError, TransportReport,
        protected::{StoreProfile, admit_group},
    },
};

pub mod replica;
mod rotating;
// Isolated catalog inspection and stopped validation have no runtime caller.
#[cfg(test)]
mod voter_catalog;
pub use crate::transport::protected::GroupKeys;
pub use rotating::{
    RotatingProviderVoterStore, RotatingVoterStore, StoppedRotatingVoter, bind_rotating_group,
    create_rotating_group_with_provider, observe_rotating_reopen,
    reopen_rotating_group_with_provider,
};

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
    bind(
        identity,
        entity,
        stores.map(Into::into),
        keys,
        fresh,
        StoreProfile::Fixed,
        &mut ReopenEvidence::default(),
    )
    .await
}

fn key_refusal(error: &ApplicationError) -> bool {
    matches!(
        error,
        ApplicationError::Protected(FixtureError::Envelope(
            storage::encryption::Error::KeyUnavailable
        ))
    )
}

async fn bind(
    identity: ConsensusIdentity,
    entity: EntityPath,
    stores: [StoreInput<'_>; 3],
    keys: GroupKeys,
    fresh: bool,
    profile: StoreProfile,
    attempt: &mut ReopenEvidence,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    attempt.stage = ReopenStage::Validating;
    attempt.started = Some(tokio::time::Instant::now());
    #[cfg(test)]
    {
        attempt.published = 0;
        attempt.recovery_calls = 0;
    }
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
    let prepared = prepare_group(&identity, &entity, stores, &options, limits, fresh).inspect_err(
        |error| {
            attempt.stage = if key_refusal(error) {
                ReopenStage::InventoryKeyRefused
            } else {
                ReopenStage::StoreRefused
            };
        },
    )?;
    if !fresh && matches!(profile, StoreProfile::Rotating) {
        for voter in &prepared {
            voter
                .physical
                .lock()
                .map_err(|_| storage::StorageError::LockPoisoned)?
                .check_rotation_activation()
                .map_err(FixtureError::from)
                .map_err(ApplicationError::from)
                .inspect_err(|_| attempt.stage = ReopenStage::StoreRefused)?;
        }
    }
    let claims = array::from_fn(|i| prepared[i].claim);
    attempt.stage = ReopenStage::AuthenticatingPeers;
    let listeners = admit_group(
        &identity,
        listeners,
        claims,
        keys,
        options.transport.io_timeout,
        profile,
    )
    .await
    .inspect_err(|_| attempt.stage = ReopenStage::PeerRefused)?;
    if !fresh && matches!(profile, StoreProfile::Rotating) {
        attempt.stage = ReopenStage::StagingWriters;
        activate_rotating_group(&prepared, attempt, None).inspect_err(|error| {
            if attempt.stage == ReopenStage::StagingWriters {
                attempt.stage = if matches!(error, DriverError::Application(e) if key_refusal(e)) {
                    ReopenStage::WriterKeyRefused
                } else {
                    ReopenStage::StoreRefused
                };
            }
        })?;
    }
    recover_owners(
        &identity, &entity, prepared, listeners, fresh, attempt, options,
    )
    .await
}

async fn recover_owners<const N: usize>(
    identity: &ConsensusIdentity,
    entity: &EntityPath,
    prepared: Vec<Prepared<'_>>,
    listeners: [crate::transport::protected::AdmittedListener; N],
    fresh: bool,
    attempt: &mut ReopenEvidence,
    options: DriverOptions,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); N], DriverError> {
    let limits = ApplicationLimits::default();
    attempt.stage = ReopenStage::Recovering;
    #[cfg(test)]
    let _ = REJOIN_STAGE.try_with(|observe| observe(attempt.stage));
    let mut peers = Vec::with_capacity(N);
    for (opened, listener) in prepared.into_iter().zip(listeners) {
        let Prepared {
            validated,
            physical,
            wrapping,
            claim,
        } = opened;
        if !fresh
            && let StoreWrapping::Fixed {
                version,
                operations,
            } = wrapping
        {
            let mut store = physical
                .lock()
                .map_err(|_| storage::StorageError::LockPoisoned)?;
            store
                .start_epoch_with_provider(version, operations)
                .map_err(FixtureError::from)
                .map_err(ApplicationError::from)?;
        }
        let shared = original::Shared::new(original::Pool::new(
            limits.max_originals,
            limits.original_bytes,
        ));
        let (store, mut projection) = Projection::new(validated, shared.clone())?;
        projection.protected_entity = Some(entity.clone());
        #[cfg(test)]
        {
            attempt.recovery_calls += 1;
        }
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
            managed: None,
        });
        peers.push((peer, handle));
    }
    attempt.stage = ReopenStage::Recovered;
    peers.try_into().map_err(|_| DriverError::Options)
}

#[cfg(test)]
tokio::task_local! {
    static REJOIN_STAGE: Box<dyn Fn(ReopenStage)>;
}

fn activate_rotating_group(
    prepared: &[Prepared<'_>],
    attempt: &mut ReopenEvidence,
    sponsors: Option<[&replica::forward::Control; 2]>,
) -> Result<(), DriverError> {
    let mut stores = prepared
        .iter()
        .map(|voter| {
            voter
                .physical
                .lock()
                .map_err(|_| storage::StorageError::LockPoisoned)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(ApplicationError::from)?;
    let mut activations = Vec::with_capacity(prepared.len());
    for (voter, store) in prepared.iter().zip(&mut stores) {
        let StoreWrapping::Rotating(wrapping) = &voter.wrapping else {
            return Err(ApplicationError::Corrupt("expected rotating store").into());
        };
        activations.push(
            store
                .prepare_rotation_activation(wrapping.operations())
                .map_err(FixtureError::from)
                .map_err(ApplicationError::from)?,
        );
    }
    if let Some(active) = sponsors {
        #[cfg(test)]
        let _ = REJOIN_STAGE.try_with(|observe| observe(ReopenStage::StagingWriters));
        // Control::live checks the service and its own Raft/application handles.
        // This is the last refusal point; never race publication or recovery.
        for control in active {
            control.live()?;
        }
    }
    // No control or wrapped key has been published yet. Each publication is
    // atomic in its own directory; disk failures can still interrupt the set.
    attempt.stage = ReopenStage::Publishing;
    #[cfg(test)]
    let _ = REJOIN_STAGE.try_with(|observe| observe(attempt.stage));
    for activation in activations {
        activation
            .publish()
            .map_err(FixtureError::from)
            .map_err(ApplicationError::from)?;
        #[cfg(test)]
        {
            attempt.published += 1;
            if attempt.interrupt_after_first {
                return Err(ApplicationError::Unknown.into());
            }
        }
    }
    Ok(())
}

fn options() -> DriverOptions {
    DriverOptions {
        // No compaction: the total protected log bounds all projected data.
        // F2 + F0 + message plus at most two copies for the V3 projection.
        // 5 * 4 MiB + 48 * 128 KiB leaves 6 MiB for indexes, framing and
        // metadata. A single 1 MiB original stays below the 4 MiB value cap.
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
    wrapping: StoreWrapping<'a>,
    claim: Claim,
}

fn prepare_group<'a>(
    identity: &ConsensusIdentity,
    entity: &EntityPath,
    stores: [StoreInput<'a>; 3],
    options: &DriverOptions,
    limits: ApplicationLimits,
    fresh: bool,
) -> Result<Vec<Prepared<'a>>, ApplicationError> {
    identity
        .voters()
        .iter()
        .zip(stores)
        .map(|(voter, input)| {
            Prepared::open(identity, entity, voter.id, input, options, limits, fresh)
        })
        .collect()
}

struct StoreInput<'a> {
    path: &'a Path,
    index: Arc<IndexSecret>,
    wrapping: StoreWrapping<'a>,
}

impl<'a> From<ProviderVoterStore<'a>> for StoreInput<'a> {
    fn from(input: ProviderVoterStore<'a>) -> Self {
        Self {
            path: input.path,
            index: input.index,
            wrapping: StoreWrapping::Fixed {
                version: input.wrapping_version,
                operations: input.wrapping,
            },
        }
    }
}

#[cfg(test)]
impl<'a> From<VoterStore<'a>> for StoreInput<'a> {
    fn from(input: VoterStore<'a>) -> Self {
        ProviderVoterStore::from(input).into()
    }
}

enum StoreWrapping<'a> {
    Fixed {
        version: u64,
        operations: &'a (dyn WrappingOperations + Sync),
    },
    Rotating(rotating::RotatingWrapping<'a>),
}

impl<'a> Prepared<'a> {
    fn open(
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        local: u64,
        input: StoreInput<'a>,
        options: &DriverOptions,
        limits: ApplicationLimits,
        fresh: bool,
    ) -> Result<Self, ApplicationError> {
        let StoreInput {
            path,
            index,
            wrapping,
        } = input;
        let group = identity.fingerprint();
        let authority =
            LocalApplicationIndex::new(identity.namespace().clone(), entity.clone(), index)?;
        let scope = authority
            .scope(scope_id(&group, local))
            .map_err(FixtureError::from)?;
        let physical = match (&wrapping, fresh) {
            (
                StoreWrapping::Fixed {
                    version,
                    operations,
                },
                true,
            ) => FixtureStore::create_fjall_with_provider(path, scope, *version, *operations),
            (
                StoreWrapping::Fixed {
                    version,
                    operations,
                },
                false,
            ) => FixtureStore::recover_fjall_with_provider(
                path,
                scope,
                *version,
                *operations,
                |key| authority.address(key),
            ),
            (StoreWrapping::Rotating(wrapping), true) => {
                FixtureStore::create_rotating_fjall_with_provider(
                    path,
                    scope,
                    wrapping.operations(),
                    wrapping.active,
                )
            }
            (StoreWrapping::Rotating(wrapping), false) => {
                FixtureStore::recover_rotating_fjall_with_provider(
                    path,
                    scope,
                    wrapping.operations(),
                    |key| authority.address(key),
                )
            }
        }
        .map_err(FixtureError::from)?;
        let active = match &wrapping {
            StoreWrapping::Fixed { .. } => None,
            StoreWrapping::Rotating(wrapping) => {
                let active = physical
                    .active_wrapping_version()
                    .map_err(FixtureError::from)?;
                if active != wrapping.active {
                    return Err(ApplicationError::Corrupt(
                        "unexpected active wrapping version",
                    ));
                }
                Some(active)
            }
        };
        let physical = Arc::new(Mutex::new(physical));
        let index = authority.attach(physical.clone(), fresh)?;
        let (profile, epoch) = index.local_peer_profile(&group)?;
        // Version the retained reader set on both profiles. A peer that
        // refuses V9/V21 in Ready must fail before it can exchange entries.
        let mut digest = Sha256::new();
        digest.update(b"switchyard retained raft compatibility v2\0");
        digest.update(epoch);
        if let Some(active) = active {
            digest.update(active.to_be_bytes());
        }
        let epoch = digest.finalize().into();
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
            wrapping,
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

pub(in crate::consensus::driver) fn checked_original(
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

pub(crate) fn check_entries(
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
