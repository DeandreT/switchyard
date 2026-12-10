//! Fixed-group routing to the real Raft/application owners. The default
//! library constructor takes process-local handles; a separate explicit
//! owner provides private loopback forwarding. Raft transport is independent.

mod loopback;
mod owner;
mod read;
mod request;

pub use loopback::{ForwardError, ForwardListener, ForwardOwner, ForwardPlacement, ForwardReport};
pub(super) use owner::Pending;
pub use read::{MAX_READY_SEQUENCES, MAX_TIMER_ENTITY_PAGE, ReadQuery, ReadValue, TimerEntityKind};
pub(super) use request::Request;

use std::sync::Arc;

use domain::{
    AdminCatalogError, BrokerError, CommandKind, EntityBinding, EntityPath, NamespaceName,
    Timestamp,
};
use storage::ConsensusBackend;
use tokio::time::{Instant, timeout_at};
use tracing::Instrument;

use super::{
    AdmissionError, DriverError, DriverOptions, DriverStatus, Receipt, Role,
    application::{
        ApplicationHandle, ApplicationLimits, ApplicationOwner, ApplicationResult,
        ApplicationStatus, ClosedApplicationOwner,
    },
};
use crate::{consensus::ConsensusIdentity, transport::TransportReport};
use request::{Answer, AttemptError, Intent, Work};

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
        "the loopback profile requires a staged peek-lock and completion for receive-and-delete"
    )]
    UnstagedReceiveDelete,
    #[error("consistent read exceeds its supported bounds")]
    InvalidRead,
    #[error(transparent)]
    Read(#[from] BrokerError),
    #[error(transparent)]
    Catalog(#[from] AdminCatalogError),
}

/// The trusted, nonblocking local clock of one replica. A client cannot
/// supply a timestamp or substitute its clock when forwarding.
#[derive(Clone)]
pub struct PrimaryClock {
    now: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    max_regression_millis: u64,
}

impl PrimaryClock {
    pub fn new(
        now: impl Fn() -> Timestamp + Send + Sync + 'static,
        max_regression_millis: u64,
    ) -> Self {
        Self {
            now: Arc::new(now),
            max_regression_millis,
        }
    }

    fn stamp(&self, floor: Timestamp) -> Result<Timestamp, PrimaryError> {
        let now = (self.now)();
        if floor.as_millis().saturating_sub(now.as_millis()) > self.max_regression_millis {
            return Err(PrimaryError::ClockRegression {
                now,
                floor,
                allowed_millis: self.max_regression_millis,
            });
        }
        Ok(now.max(floor))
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
pub struct PrimaryReplica(ApplicationHandle);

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
}

/// Retains the actual application owner. Run and finish borrow the same
/// original; recovery keeps both its immutable identity and the local clock.
#[must_use = "retain and finish the original primary owner"]
pub struct PrimaryOwner {
    owner: ApplicationOwner,
    clock: PrimaryClock,
}

pub struct ClosedPrimaryOwner {
    owner: ClosedApplicationOwner,
    clock: PrimaryClock,
}

impl PrimaryOwner {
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
        let primary = Self::with_clock(owner, handle, clock);
        #[cfg(feature = "consensus-publication-observation")]
        if fresh && super::publication_observation::record() {
            tracing::debug!(target: "switchyard_publication", event = "startup_primary_bound", voter = local);
        }
        Ok(primary)
    }

    fn with_clock(
        mut owner: ApplicationOwner,
        handle: ApplicationHandle,
        clock: PrimaryClock,
    ) -> (Self, PrimaryReplica) {
        owner.set_primary_clock(clock.clone());
        (Self { owner, clock }, PrimaryReplica(handle))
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
        let Self { owner, clock } = self;
        match owner.into_closed() {
            Ok(owner) => Ok(ClosedPrimaryOwner { owner, clock }),
            Err(owner) => Err(Box::new(Self {
                owner: *owner,
                clock,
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
        Ok(PrimaryOwner::with_clock(owner, handle, self.clock))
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
    },
    Loopback(loopback::ForwardRouter),
}

enum Reply {
    Read(ReadResult),
    Mutation(ApplicationResult),
}

impl PrimaryRouter {
    pub fn new(
        placement: ConsensusIdentity,
        mut replicas: [PrimaryReplica; 3],
        ingress: u64,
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
            target: Target::InProcess { replicas, ingress },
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

    pub async fn read(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
        deadline: Instant,
    ) -> Result<ReadResult, PrimaryError> {
        self.check_namespace(namespace)?;
        query.validate()?;
        match self.route(Work::Read(query), deadline).await? {
            Reply::Read(result) => Ok(result),
            Reply::Mutation(_) => Err(PrimaryError::InvalidRead),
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
        if matches!(&self.target, Target::Loopback(_)) {
            loopback::check_command(intent.kind())?;
        }
        let work = Work::Mutate(intent.encode(self.placement.namespace())?);
        match self.route(work, deadline).await? {
            Reply::Mutation(result) => Ok(result),
            Reply::Read(_) => Err(PrimaryError::Unknown),
        }
    }

    async fn route(&self, work: Work, deadline: Instant) -> Result<Reply, PrimaryError> {
        let (replicas, ingress) = match &self.target {
            Target::InProcess { replicas, ingress } => (replicas, *ingress),
            Target::Loopback(router) => return router.route(work, deadline).await,
        };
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
    }
}
