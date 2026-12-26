//! Fixed-group routing to the real Raft/application owners. The default
//! library constructor takes process-local handles; a separate explicit
//! owner provides private loopback or authenticated voter forwarding.

mod leases;
mod loopback;
pub use leases::NamespaceLeases;
mod managed_forward;
mod owner;
mod read;
mod request;

pub use super::application::{
    AuthorizedMutationOutcome, AuthorizedMutationResult, ManagedApplicationReceipt,
    ManagedPolicyProfile, ManagedSubmissionOutcome, PolicyMutationOutcome, PolicyMutationResult,
};
pub use loopback::{
    ForwardError, ForwardListener, ForwardOwner, ForwardPlacement, ForwardReport, Ingress,
    IngressToken, ORDINARY_FORWARD_ALPN, OrdinaryVoterError, PreparedOrdinaryVoter,
};
pub use managed_forward::{
    MANAGED_FORWARD_ALPN, ManagedForwardError, ManagedForwardHandle, ManagedForwardListener,
    ManagedForwardOwner, ManagedForwardPlacement, ManagedForwardReport, ManagedForwardTls,
    managed_forward_hello_bytes,
};
pub(super) use owner::Pending;
pub use read::{MAX_READY_SEQUENCES, MAX_TIMER_ENTITY_PAGE, ReadQuery, ReadValue, TimerEntityKind};
pub(super) use request::Request;

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use auth::policy_admin::{
    PolicyAdminError, PolicyAuthority, PolicyMutation, PrincipalTuple, SealedActor, StewardCommand,
};
use domain::{
    AdminCatalogError, BrokerError, CommandKind, DestinationDeliveryOutcome, EntityBinding,
    EntityPath, ForwardingDestinationOperation, ForwardingOutboxEntry, ForwardingOutboxOperation,
    ForwardingSourceMutation, ManagedProposal, NamespaceName, PlacementBoundAuthority,
    PlacementGroupTransaction, SequenceNumber, Timestamp, TransactionPlacement,
};
use storage::ConsensusBackend;
use tokio::time::{Instant, timeout_at};
use tracing::Instrument;

use super::{
    AdmissionError, DriverError, DriverOptions, DriverStatus, Receipt, Role,
    application::{
        ApplicationError, ApplicationHandle, ApplicationLimits, ApplicationOwner,
        ApplicationResult, ApplicationStatus, ClosedApplicationOwner, ManagedCompletion,
    },
};
use crate::{
    consensus::{ConsensusIdentity, QuorumForwardingPlan},
    transport::TransportReport,
};
use request::{Answer, AttemptError, Intent, RequestWork, Work};

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, thiserror::Error)]
pub enum PrimaryError {
    #[error("replica set or ingress differs from the immutable placement")]
    PlacementMismatch,
    #[error("namespace is not assigned to this group")]
    WrongNamespace,
    #[error("primary or quorum unavailable before admission")]
    Unavailable,
    #[error("mutation may have committed or applied; do not automatically resubmit")]
    Unknown,
    #[error("clock reads {now}, behind the retained stamp {floor} by more than {allowed_millis}ms")]
    ClockRegression {
        now: Timestamp,
        floor: Timestamp,
        allowed_millis: u64,
    },
    #[error("invalid durable command: {0}")]
    InvalidCommand(#[from] domain::DurableProposalError),
    #[error(
        "ordinary forwarding requires a staged peek-lock and completion for receive-and-delete"
    )]
    UnstagedReceiveDelete,
    #[error("consistent read exceeds its supported bounds")]
    InvalidRead,
    #[error(transparent)]
    Read(#[from] BrokerError),
    #[error(transparent)]
    Catalog(#[from] AdminCatalogError),
    #[error(transparent)]
    Policy(#[from] PolicyAdminError),
}

/// The trusted, nonblocking local clock of one replica. A client cannot
/// supply a timestamp or substitute its clock when forwarding.
#[derive(Clone)]
pub struct PrimaryClock {
    now: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    max_regression_millis: u64,
    stamp_counter: Option<Arc<AtomicU64>>,
}

impl PrimaryClock {
    pub fn new(
        now: impl Fn() -> Timestamp + Send + Sync + 'static,
        max_regression_millis: u64,
    ) -> Self {
        Self {
            now: Arc::new(now),
            max_regression_millis,
            stamp_counter: None,
        }
    }

    /// Count real stamp attempts separately from nonmutating observations.
    pub fn with_stamp_counter(mut self, counter: Arc<AtomicU64>) -> Self {
        self.stamp_counter = Some(counter);
        self
    }

    fn check(&self, floor: Timestamp) -> Result<Timestamp, PrimaryError> {
        let now = (self.now)();
        if floor.as_millis().saturating_sub(now.as_millis()) > self.max_regression_millis {
            return Err(PrimaryError::ClockRegression {
                now,
                floor,
                allowed_millis: self.max_regression_millis,
            });
        }
        Ok(now)
    }

    fn stamp(&self, floor: Timestamp) -> Result<Timestamp, PrimaryError> {
        if let Some(counter) = &self.stamp_counter {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        self.check(floor).map(|now| now.max(floor))
    }
}

#[derive(Debug)]
pub struct ReadResult {
    pub term: u64,
    pub read_index: u64,
    pub applied_index: u64,
    pub value: ReadValue,
}

/// Cloneable replica endpoint for a local router. It exposes no raw stamped
/// submissions, direct domain reads, or storage handles.
#[derive(Clone)]
pub struct PrimaryReplica(
    ApplicationHandle,
    Option<Arc<crate::transport::VoterPlacement>>,
);

impl PrimaryReplica {
    pub fn status(&self) -> ApplicationStatus {
        self.0.status()
    }

    pub fn driver_status(&self) -> DriverStatus {
        self.0.driver_status()
    }

    pub fn campaign(&self) -> Result<Receipt<()>, AdmissionError> {
        self.0.campaign()
    }

    pub fn tick(&self) -> Result<Receipt<()>, AdmissionError> {
        self.0.tick()
    }

    pub fn retire(&self) {
        self.0.retire();
    }

    pub fn submit_managed(
        &self,
        proposal: &ManagedProposal,
        expected_term: u64,
    ) -> Result<ManagedApplicationReceipt, ApplicationError> {
        self.0.submit_managed(proposal, expected_term)
    }
}

/// Retains the actual application owner. Run and finish borrow the same
/// original; recovery keeps both its immutable identity and the local clock.
#[must_use = "retain and finish the original primary owner"]
pub struct PrimaryOwner {
    owner: ApplicationOwner,
    clock: PrimaryClock,
    trust: Option<Arc<crate::transport::VoterPlacement>>,
}

pub struct ClosedPrimaryOwner {
    owner: ClosedApplicationOwner,
    clock: PrimaryClock,
    trust: Option<Arc<crate::transport::VoterPlacement>>,
}

impl PrimaryOwner {
    /// Bind the retained primary to mutual TLS Raft transport. The closed
    /// owner retains this trust and checks it again before reopening storage.
    #[expect(clippy::too_many_arguments)]
    pub async fn bind_tls<B: ConsensusBackend>(
        identity: ConsensusIdentity,
        local: u64,
        options: DriverOptions,
        limits: ApplicationLimits,
        clock: PrimaryClock,
        fresh: bool,
        tls: crate::transport::RaftTls,
        factory: impl FnOnce() -> Result<B, storage::StorageError>,
    ) -> Result<(Self, PrimaryReplica), DriverError> {
        let trust = Arc::new(tls.placement().clone());
        let (owner, handle) = ApplicationOwner::bind_with_transport(
            identity,
            local,
            options,
            limits,
            fresh,
            Some(tls),
            factory,
        )
        .await?;
        Ok(Self::with_clock(owner, handle, clock, Some(trust)))
    }

    pub async fn bind<B: ConsensusBackend>(
        identity: ConsensusIdentity,
        local: u64,
        options: DriverOptions,
        limits: ApplicationLimits,
        clock: PrimaryClock,
        fresh: bool,
        factory: impl FnOnce() -> Result<B, storage::StorageError>,
    ) -> Result<(Self, PrimaryReplica), DriverError> {
        let (owner, handle) =
            ApplicationOwner::bind(identity, local, options, limits, fresh, factory).await?;
        let primary = Self::with_clock(owner, handle, clock, None);
        #[cfg(feature = "consensus-publication-observation")]
        if fresh && super::publication_observation::record() {
            tracing::debug!(target: "switchyard_publication", event = "startup_primary_bound", voter = local);
        }
        Ok(primary)
    }

    /// Opt-in managed namespace policy primary owner. Refuses unauthenticated
    /// user operations and legacy non-V16 proposals.
    #[expect(clippy::too_many_arguments)]
    pub async fn bind_managed<B: ConsensusBackend>(
        identity: ConsensusIdentity,
        local: u64,
        options: DriverOptions,
        limits: ApplicationLimits,
        clock: PrimaryClock,
        fresh: bool,
        profile: ManagedPolicyProfile,
        factory: impl FnOnce() -> Result<B, storage::StorageError>,
    ) -> Result<(Self, PrimaryReplica), DriverError> {
        let (owner, handle) = ApplicationOwner::bind_managed(
            identity, local, options, limits, fresh, profile, factory,
        )
        .await?;
        Ok(Self::with_clock(owner, handle, clock, None))
    }

    fn with_clock(
        mut owner: ApplicationOwner,
        handle: ApplicationHandle,
        clock: PrimaryClock,
        trust: Option<Arc<crate::transport::VoterPlacement>>,
    ) -> (Self, PrimaryReplica) {
        owner.set_primary_clock(clock.clone());
        let replica = PrimaryReplica(handle, trust.clone());
        (
            Self {
                owner,
                clock,
                trust,
            },
            replica,
        )
    }

    pub async fn run(&mut self) -> TransportReport {
        self.owner.run().await
    }

    pub async fn finish(&mut self) -> TransportReport {
        self.owner.finish().await
    }

    pub fn error(&self) -> Option<&DriverError> {
        self.owner.error()
    }

    pub fn panic_payload(&self) -> Option<&(dyn std::any::Any + Send)> {
        self.owner.panic_payload()
    }

    pub fn into_closed(self) -> Result<ClosedPrimaryOwner, Box<Self>> {
        let Self {
            owner,
            clock,
            trust,
        } = self;
        match owner.into_closed() {
            Ok(owner) => Ok(ClosedPrimaryOwner {
                owner,
                clock,
                trust,
            }),
            Err(owner) => Err(Box::new(Self {
                owner: *owner,
                clock,
                trust,
            })),
        }
    }

    #[cfg(feature = "consensus-driver-testkit")]
    pub fn network_control(&self) -> super::testing::NetworkControl {
        self.owner.network_control()
    }
}

impl ClosedPrimaryOwner {
    pub async fn reopen(self) -> Result<(PrimaryOwner, PrimaryReplica), DriverError> {
        let (owner, handle) = self.owner.reopen().await?;
        Ok(PrimaryOwner::with_clock(
            owner, handle, self.clock, self.trust,
        ))
    }
}

/// One immutable namespace/group and exactly its three configured voters. A
/// router never discovers, updates or provisions placement.
#[derive(Clone)]
pub struct PrimaryRouter {
    placement: ConsensusIdentity,
    target: Target,
}

#[derive(Clone)]
enum Target {
    InProcess {
        replicas: [PrimaryReplica; 3],
        ingress: usize,
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        protected_entity: Option<EntityPath>,
    },
    Loopback(loopback::ForwardRouter),
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    ProtectedForward(Box<super::application::protected::replica::forward::Control>),
    ManagedForward(Box<managed_forward::ManagedForwardRouter>),
}

/// One matched Safe ReadIndex and the owner's Raft positions in that turn.
/// A lagging observation is diagnostic only, never permission to serve.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Barrier {
    pub owner: u64,
    pub term: u64,
    pub read_index: u64,
    pub applied: u64,
    pub committed: u64,
    /// Effective primary time at the admission gate; None on regression.
    pub clock: Option<Timestamp>,
    pub frontiers: [TimerFrontier; 7],
}

/// The worker's independent indexes, in the fixed order used by Barrier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TimerFamily {
    TopicActivation,
    TopicHistory,
    QueueActivation,
    QueueHistory,
    Locks,
    Messages,
    Sessions,
}

impl TimerFamily {
    pub const ALL: [Self; 7] = [
        Self::TopicActivation,
        Self::TopicHistory,
        Self::QueueActivation,
        Self::QueueHistory,
        Self::Locks,
        Self::Messages,
        Self::Sessions,
    ];
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum TimerFrontier {
    Unknown,
    Empty,
    First(Timestamp),
}

enum Reply {
    Observation(Barrier),
    Read(ReadResult),
    Mutation(ApplicationResult),
}

#[allow(clippy::large_enum_variant)]
pub(super) enum ManagedReply {
    Read(ReadResult),
    Command(ApplicationResult),
    PolicyMutation(PolicyMutationResult),
    Authorized(AuthorizedMutationResult),
}

impl PrimaryRouter {
    pub fn new(
        placement: ConsensusIdentity,
        replicas: [PrimaryReplica; 3],
        ingress: u64,
    ) -> Result<Self, PrimaryError> {
        Self::in_process(
            placement,
            replicas,
            ingress,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            None,
        )
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub(super) fn protected(
        placement: ConsensusIdentity,
        handles: [ApplicationHandle; 3],
        ingress: u64,
        entity: EntityPath,
    ) -> Result<Self, PrimaryError> {
        Self::in_process(
            placement,
            handles.map(|handle| PrimaryReplica(handle, None)),
            ingress,
            Some(entity),
        )
    }

    fn in_process(
        placement: ConsensusIdentity,
        mut replicas: [PrimaryReplica; 3],
        ingress: u64,
        #[cfg(any(test, feature = "protected-peer-fixture"))] protected_entity: Option<EntityPath>,
    ) -> Result<Self, PrimaryError> {
        replicas.sort_by_key(|replica| replica.0.local());
        if !placement
            .voters()
            .iter()
            .zip(&replicas)
            .all(|(voter, replica)| {
                replica.0.identity() == &placement && replica.0.local() == voter.id
            })
        {
            return Err(PrimaryError::PlacementMismatch);
        }
        let ingress = replicas
            .iter()
            .position(|replica| replica.0.local() == ingress)
            .ok_or(PrimaryError::PlacementMismatch)?;
        Ok(Self {
            placement,
            target: Target::InProcess {
                replicas,
                ingress,
                #[cfg(any(test, feature = "protected-peer-fixture"))]
                protected_entity,
            },
        })
    }

    pub fn namespace(&self) -> &NamespaceName {
        self.placement.namespace()
    }

    pub fn placement(&self) -> &ConsensusIdentity {
        &self.placement
    }

    pub async fn propose(
        &self,
        namespace: &NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_namespace(namespace)?;
        let trace = queue_create_trace(namespace, &entity, &kind);
        let mutation = self.mutate(Intent::Named(entity, kind), deadline);
        let span = match trace {
            Some(QueueCreateTrace::Session) => {
                tracing::debug_span!(target: "switchyard_receipt", "native_session_queue_create")
            }
            #[cfg(feature = "consensus-publication-observation")]
            Some(QueueCreateTrace::Publication) => {
                tracing::debug_span!(target: "switchyard_receipt", "native_publication_queue_create")
            }
            None => return mutation.await,
        };
        mutation.instrument(span).await
    }

    pub async fn propose_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_namespace(binding.namespace())?;
        self.mutate(Intent::Bound(binding, kind), deadline).await
    }

    /// Submits one immutable placement-group transaction (V17) through the
    /// primary's fresh quorum barrier, single timestamp stamp, and atomic
    /// indexed apply under the caller's original monotonic `deadline`.
    pub async fn propose_transaction(
        &self,
        transaction: PlacementGroupTransaction,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_namespace(transaction.placement().namespace())?;
        let expected = TransactionPlacement::new(
            self.placement.namespace().clone(),
            self.placement.fingerprint(),
        );
        if transaction.placement() != &expected {
            return Err(PrimaryError::PlacementMismatch);
        }
        self.mutate(Intent::Transaction(transaction), deadline)
            .await
    }

    /// Trusted in-process source ingress, bounded by the original quorum
    /// plan's deadline even if the caller supplies a later deadline.
    pub async fn commit_forwarding_source(
        &self,
        route: &QuorumForwardingPlan,
        mutation: ForwardingSourceMutation,
        incoming_hops: u8,
        limit_bytes: Option<u64>,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        let operation = ForwardingOutboxOperation::commit_source(
            route.plan(),
            mutation,
            incoming_hops,
            limit_bytes,
            route.destination_observation().observed_term(),
        );
        self.propose_forwarding_outbox(operation, deadline.min(route.deadline()))
            .await
    }

    /// Trusted in-process completion ingress. The outcome must come from the
    /// destination commit boundary; the source checks the exact stored route.
    pub async fn complete_forwarding_obligation(
        &self,
        source: PlacementBoundAuthority,
        sequence: SequenceNumber,
        outcome: &DestinationDeliveryOutcome,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        let operation = ForwardingOutboxOperation::complete_obligation(source, sequence, outcome)?;
        self.propose_forwarding_outbox(operation, deadline).await
    }

    async fn propose_forwarding_outbox(
        &self,
        operation: ForwardingOutboxOperation,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_private_forwarding_placement(operation.placement())?;
        self.mutate(Intent::ForwardingOutbox(Box::new(operation)), deadline)
            .await
    }

    /// Trusted in-process provisioning by the destination owner. Delivery
    /// attempts do not carry a quota override or a new forwarding grant.
    pub async fn configure_forwarding_destination(
        &self,
        destination: PlacementBoundAuthority,
        sources: &[TransactionPlacement],
        limit_bytes: u64,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        let operation =
            ForwardingDestinationOperation::configure(destination, sources, limit_bytes)?;
        self.propose_forwarding_delivery(operation, deadline).await
    }

    pub(in crate::consensus) async fn deliver_forwarding(
        &self,
        entry: ForwardingOutboxEntry,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.propose_forwarding_delivery(ForwardingDestinationOperation::deliver(entry), deadline)
            .await
    }

    async fn propose_forwarding_delivery(
        &self,
        operation: ForwardingDestinationOperation,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_private_forwarding_placement(operation.placement())?;
        self.mutate(Intent::ForwardingDelivery(Box::new(operation)), deadline)
            .await
    }

    pub(in crate::consensus) fn check_private_forwarding_placement(
        &self,
        placement: &TransactionPlacement,
    ) -> Result<(), PrimaryError> {
        if !matches!(
            self.target,
            Target::InProcess {
                #[cfg(any(test, feature = "protected-peer-fixture"))]
                protected_entity: None,
                ..
            }
        ) {
            return Err(PrimaryError::Unavailable);
        }
        self.check_namespace(placement.namespace())?;
        if placement.fingerprint() != &self.placement.fingerprint() {
            return Err(PrimaryError::PlacementMismatch);
        }
        Ok(())
    }

    pub async fn read(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
        deadline: Instant,
    ) -> Result<ReadResult, PrimaryError> {
        self.check_namespace(namespace)?;
        if let Some(authority) = query.forwarding_authority() {
            self.check_private_forwarding_placement(authority.placement())?;
        }
        if matches!(
            query,
            ReadQuery::NamespacePolicy
                | ReadQuery::NativeAdminEntity(_)
                | ReadQuery::NativeAdminSubscription { .. }
        ) {
            return Err(PrimaryError::InvalidRead);
        }
        query.validate()?;
        match self.route(Work::Read(query), deadline).await? {
            Reply::Read(result) => Ok(result),
            Reply::Mutation(_) | Reply::Observation(_) => Err(PrimaryError::InvalidRead),
        }
    }

    /// One-time quorum-committed namespace policy bootstrap (opt-in managed
    /// mode only). Refused on unauthenticated `SWLOCAL1` loopback forwarding.
    pub async fn bootstrap_namespace_policy(
        &self,
        namespace: &NamespaceName,
        authority: PolicyAuthority,
        stewards: Vec<PrincipalTuple>,
        deadline: Instant,
    ) -> Result<PolicyMutationResult, PrimaryError> {
        self.check_namespace(namespace)?;
        let mutation = PolicyMutation::Bootstrap {
            authority,
            stewards,
        };
        let payload = mutation.encode()?;
        let proposal =
            ManagedProposal::policy_mutation(namespace.clone(), Timestamp::UNIX_EPOCH, payload)?
                .encode()?;
        let wire = managed_forward::WireRequest::PolicyMutation {
            proposal,
            actor: None,
        };
        match self.route_managed(wire, deadline).await? {
            ManagedReply::PolicyMutation(result) => Ok(result),
            _ => Err(PrimaryError::Unknown),
        }
    }

    /// Steward policy-administration mutation (exact `expected_revision`).
    /// Refused on unauthenticated `SWLOCAL1` loopback forwarding.
    pub async fn mutate_namespace_policy(
        &self,
        namespace: &NamespaceName,
        actor: SealedActor,
        command: StewardCommand,
        deadline: Instant,
    ) -> Result<PolicyMutationResult, PrimaryError> {
        self.check_namespace(namespace)?;
        let actor_bytes = actor.encode_evidence()?;
        let mutation = PolicyMutation::Steward { actor, command };
        let payload = mutation.encode()?;
        let proposal =
            ManagedProposal::policy_mutation(namespace.clone(), Timestamp::UNIX_EPOCH, payload)?
                .encode()?;
        let wire = managed_forward::WireRequest::PolicyMutation {
            proposal,
            actor: Some(actor_bytes),
        };
        match self.route_managed(wire, deadline).await? {
            ManagedReply::PolicyMutation(result) => Ok(result),
            _ => Err(PrimaryError::Unknown),
        }
    }

    /// Authorized consistent read (including `ReadQuery::NamespacePolicy`).
    /// Refused on unauthenticated `SWLOCAL1` loopback forwarding.
    pub async fn read_authorized(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
        actor: SealedActor,
        deadline: Instant,
    ) -> Result<ReadResult, PrimaryError> {
        self.check_namespace(namespace)?;
        query.validate()?;
        let actor_bytes = actor.encode_evidence()?;
        let wire = managed_forward::WireRequest::AuthorizedRead {
            query,
            actor: actor_bytes,
        };
        match self.route_managed(wire, deadline).await? {
            ManagedReply::Read(result) => Ok(result),
            _ => Err(PrimaryError::InvalidRead),
        }
    }

    /// Owner-internal maintenance read (`TimerEntities` / `LastAppliedTime`).
    pub async fn read_maintenance(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
        deadline: Instant,
    ) -> Result<ReadResult, PrimaryError> {
        self.check_namespace(namespace)?;
        query.validate()?;
        let wire = managed_forward::WireRequest::MaintenanceRead { query };
        match self.route_managed(wire, deadline).await? {
            ManagedReply::Read(result) => Ok(result),
            _ => Err(PrimaryError::InvalidRead),
        }
    }

    /// Authorized operational broker mutation routed with sealed actor evidence.
    pub async fn propose_authorized(
        &self,
        namespace: &NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        actor: SealedActor,
        deadline: Instant,
    ) -> Result<AuthorizedMutationResult, PrimaryError> {
        self.check_namespace(namespace)?;
        let inner = domain::DurableProposal::unbound(domain::Command::new(
            namespace.clone(),
            entity,
            Timestamp::UNIX_EPOCH,
            kind,
        ));
        self.mutate_authorized_inner(inner, actor, deadline).await
    }

    /// Authorized bound operational broker mutation routed with sealed actor evidence.
    pub async fn propose_bound_authorized(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        actor: SealedActor,
        deadline: Instant,
    ) -> Result<AuthorizedMutationResult, PrimaryError> {
        self.check_namespace(binding.namespace())?;
        let command = domain::Command::new(
            binding.namespace().clone(),
            binding.target().clone(),
            Timestamp::UNIX_EPOCH,
            kind,
        );
        let inner = domain::DurableProposal::bound(domain::BoundCommand::new(binding, command))?;
        self.mutate_authorized_inner(inner, actor, deadline).await
    }

    /// Explicit owner-internal sealed maintenance mutation (timer/expiry sweeps only).
    pub async fn propose_maintenance(
        &self,
        namespace: &NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_namespace(namespace)?;
        let inner = domain::DurableProposal::unbound(domain::Command::new(
            namespace.clone(),
            entity,
            Timestamp::UNIX_EPOCH,
            kind,
        ));
        let proposal = ManagedProposal::maintenance_command(inner)?.encode()?;
        let wire = managed_forward::WireRequest::MaintenanceMutation { proposal };
        match self.route_managed(wire, deadline).await? {
            ManagedReply::Command(result) => Ok(result),
            _ => Err(PrimaryError::Unknown),
        }
    }

    async fn mutate_authorized_inner(
        &self,
        inner: domain::DurableProposal,
        actor: SealedActor,
        deadline: Instant,
    ) -> Result<AuthorizedMutationResult, PrimaryError> {
        if Instant::now() >= deadline {
            return Err(PrimaryError::Unavailable);
        }
        let actor_bytes = actor.encode_evidence()?;
        let proposal = ManagedProposal::authorized_command(actor_bytes.clone(), inner)?.encode()?;
        let wire = managed_forward::WireRequest::AuthorizedMutation {
            proposal,
            actor: actor_bytes,
        };
        match self.route_managed(wire, deadline).await? {
            ManagedReply::Authorized(result) => Ok(result),
            _ => Err(PrimaryError::Unknown),
        }
    }

    async fn route_managed(
        &self,
        wire: managed_forward::WireRequest,
        deadline: Instant,
    ) -> Result<ManagedReply, PrimaryError> {
        if Instant::now() >= deadline {
            return Err(PrimaryError::Unavailable);
        }
        match &self.target {
            // Ordinary voter authentication grants no managed policy authority.
            Target::Loopback(_) => Err(PrimaryError::Unavailable),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Target::ProtectedForward(_) => Err(PrimaryError::Unavailable),
            Target::ManagedForward(router) => router.route_managed(wire, deadline).await,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Target::InProcess {
                protected_entity: Some(_),
                ..
            } => Err(PrimaryError::Unavailable),
            Target::InProcess {
                replicas, ingress, ..
            } => {
                let (work, actor, maintenance) =
                    wire.into_owner_work(self.placement.namespace())?;
                let ingress_status = replicas[*ingress].driver_status();
                let mut route = [0, 1, 2];
                route.sort_by_cached_key(|&i| {
                    let replica = &replicas[i];
                    let status = replica.driver_status();
                    (
                        status.retired,
                        status.role != Role::Leader,
                        std::cmp::Reverse(status.term),
                        replica.0.local() != ingress_status.leader_id,
                        i != *ingress,
                    )
                });
                for i in route {
                    if Instant::now() >= deadline {
                        break;
                    }
                    match attempt_managed_local(
                        &replicas[i],
                        work.clone(),
                        actor.clone(),
                        maintenance,
                        deadline,
                    )
                    .await
                    {
                        Ok(answer) => return Ok(answer),
                        Err(AttemptError::Reroute) => {}
                        Err(AttemptError::Terminal(error)) => return Err(error),
                    }
                }
                Err(PrimaryError::Unavailable)
            }
        }
    }

    fn check_namespace(&self, namespace: &NamespaceName) -> Result<(), PrimaryError> {
        if namespace != self.placement.namespace() {
            return Err(PrimaryError::WrongNamespace);
        }
        Ok(())
    }

    async fn mutate(
        &self,
        intent: Intent,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        if Instant::now() >= deadline {
            if !super::receipt_span().is_disabled() {
                tracing::debug!(target: "switchyard_receipt", "mutation deadline expired before routing");
            }
            return Err(PrimaryError::Unavailable);
        }
        if matches!(&self.target, Target::Loopback(_))
            && let Some(kind) = intent.kind()
        {
            loopback::check_command(kind)?;
        }
        let work = Work::Mutate(intent.encode(self.placement.namespace())?);
        match self.route(work, deadline).await? {
            Reply::Mutation(result) => Ok(result),
            Reply::Read(_) | Reply::Observation(_) => Err(PrimaryError::Unknown),
        }
    }

    #[cfg(test)]
    pub(in crate::consensus::driver) async fn assert_observe_rejected_at_ingress(
        &self,
        deadline: Instant,
    ) {
        assert!(matches!(
            self.route(Work::Observe, deadline).await,
            Err(PrimaryError::Unavailable)
        ));
    }

    async fn route(&self, work: Work, deadline: Instant) -> Result<Reply, PrimaryError> {
        let (replicas, ingress) = match &self.target {
            Target::InProcess {
                replicas,
                ingress,
                #[cfg(any(test, feature = "protected-peer-fixture"))]
                protected_entity,
            } => {
                #[cfg(any(test, feature = "protected-peer-fixture"))]
                if let Some(entity) = protected_entity {
                    // Check the intent before any owner dispatch. The elected
                    // owner rechecks the stamped original against live state.
                    match &work {
                        Work::Observe => return Err(PrimaryError::Unavailable),
                        Work::Read(query) => query.check_protected(entity)?,
                        Work::Mutate(bytes) => {
                            super::application::protected::checked_original(
                                self.namespace(),
                                entity,
                                bytes,
                            )
                            .map_err(|_| domain::DurableProposalError::InvalidAuthority)?;
                        }
                    }
                }
                (replicas, *ingress)
            }
            Target::Loopback(router) => return router.route(work, deadline).await,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Target::ProtectedForward(control) => return control.route(work, deadline).await,
            Target::ManagedForward(_) => {
                return Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated));
            }
        };
        // A protected replica has zero observation credits. Falling through
        // to that later refusal would otherwise return the same error.
        #[cfg(test)]
        assert!(
            !matches!(work, Work::Observe),
            "observation reached local dispatch"
        );
        let ingress_status = replicas[ingress].driver_status();
        let mut route = [0, 1, 2];
        route.sort_by_cached_key(|&i| {
            let replica = &replicas[i];
            let status = replica.driver_status();
            // Diagnostics order bounded attempts ONLY. The destination checks
            // its actual role/term and runs the owner-side quorum barrier.
            (
                status.retired,
                status.role != Role::Leader,
                std::cmp::Reverse(status.term),
                replica.0.local() != ingress_status.leader_id,
                i != ingress,
            )
        });
        for i in route {
            if Instant::now() >= deadline {
                break;
            }
            match attempt_local(&replicas[i], work.clone(), deadline).await {
                Ok(answer) => return Ok(answer),
                Err(AttemptError::Reroute) => {}
                Err(AttemptError::Terminal(error)) => return Err(error),
            }
        }
        Err(PrimaryError::Unavailable)
    }
}

enum QueueCreateTrace {
    Session,
    #[cfg(feature = "consensus-publication-observation")]
    Publication,
}

fn queue_create_trace(
    namespace: &NamespaceName,
    entity: &EntityPath,
    kind: &CommandKind,
) -> Option<QueueCreateTrace> {
    if !matches!(kind, CommandKind::CreateQueue { .. })
        || namespace.as_str() != "tenant"
        || !tracing::enabled!(target: "switchyard_receipt", tracing::Level::DEBUG)
    {
        return None;
    }
    if entity.as_str() == "sessions"
        && std::env::var_os("SWITCHYARD_TRACE_SESSION_QUEUE_CREATE").is_some()
    {
        return Some(QueueCreateTrace::Session);
    }
    #[cfg(feature = "consensus-publication-observation")]
    if entity.as_str() == "healthy-create"
        && std::env::var_os("SWITCHYARD_TRACE_PUBLICATION_QUEUE_CREATE").is_some()
    {
        return Some(QueueCreateTrace::Publication);
    }
    None
}

async fn attempt_local(
    replica: &PrimaryReplica,
    work: Work,
    deadline: Instant,
) -> Result<Reply, AttemptError> {
    let status = replica.driver_status();
    let receipt_trace = super::receipt_span();
    if !receipt_trace.is_disabled() {
        tracing::debug!(target: "switchyard_receipt", voter = replica.0.local(), role = ?status.role,
            term = status.term, leader = status.leader_id, ?deadline, "local owner dispatch");
    }
    if status.retired {
        if !receipt_trace.is_disabled() {
            tracing::debug!(target: "switchyard_receipt", "local replica retired before enqueue");
        }
        return Err(AttemptError::Reroute);
    }
    match request::attempt(&replica.0, work, status.term, deadline).await? {
        Answer::Observation(sample) => Ok(Reply::Observation(sample)),
        Answer::Read(result) => Ok(Reply::Read(result)),
        Answer::Admitted(mut receipt) => match timeout_at(deadline, receipt.wait()).await {
            Ok(Ok(result)) => Ok(Reply::Mutation(result)),
            other => {
                if !receipt_trace.is_disabled() {
                    tracing::debug!(target: "switchyard_receipt", deadline_expired = other.is_err(),
                        "admitted receipt wait ended without indexed result");
                }
                Err(AttemptError::Terminal(PrimaryError::Unknown))
            }
        },
        Answer::ManagedAdmitted(_) => Err(AttemptError::Terminal(PrimaryError::Unknown)),
    }
}

async fn attempt_managed_local(
    replica: &PrimaryReplica,
    work: RequestWork,
    actor: Option<SealedActor>,
    maintenance: bool,
    deadline: Instant,
) -> Result<ManagedReply, AttemptError> {
    let status = replica.driver_status();
    if status.retired {
        return Err(AttemptError::Reroute);
    }
    match request::attempt_managed(&replica.0, work, actor, maintenance, status.term, deadline)
        .await?
    {
        Answer::Observation(_) => Err(AttemptError::Terminal(PrimaryError::Unavailable)),
        Answer::Read(result) => Ok(ManagedReply::Read(result)),
        Answer::Admitted(mut receipt) => match timeout_at(deadline, receipt.wait()).await {
            Ok(Ok(result)) => Ok(ManagedReply::Command(result)),
            _ => Err(AttemptError::Terminal(PrimaryError::Unknown)),
        },
        Answer::ManagedAdmitted(mut receipt) => match timeout_at(deadline, receipt.wait()).await {
            Ok(Ok(ManagedCompletion::Command(result))) => {
                if maintenance {
                    Ok(ManagedReply::Command(result))
                } else {
                    Ok(ManagedReply::Authorized(AuthorizedMutationResult {
                        term: result.term,
                        raft_index: result.raft_index,
                        application_ordinal: result.application_ordinal,
                        outcome: AuthorizedMutationOutcome::Applied(result.outcome),
                    }))
                }
            }
            Ok(Ok(ManagedCompletion::PolicyMutation(result))) => {
                Ok(ManagedReply::PolicyMutation(result))
            }
            Ok(Ok(ManagedCompletion::AuthorizedPolicyRefused {
                term,
                raft_index,
                application_ordinal,
                error,
            })) => Ok(ManagedReply::Authorized(AuthorizedMutationResult {
                term,
                raft_index,
                application_ordinal,
                outcome: AuthorizedMutationOutcome::PolicyRefused(error),
            })),
            _ => Err(AttemptError::Terminal(PrimaryError::Unknown)),
        },
    }
}
