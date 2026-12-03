//! Isolated, process-local routing to a fixed group's real Raft/application
//! owners. Peer replication still uses the existing TCP transport.

mod owner;
mod request;

pub(super) use owner::Pending;
pub(super) use request::Request;

use std::sync::Arc;

use domain::{
    BrokerError, CommandKind, EntityBinding, EntityPath, NamespaceName, SequenceNumber, Timestamp,
};
use storage::ConsensusBackend;
use tokio::time::{Instant, timeout_at};

use super::{
    AdmissionError, DriverError, DriverOptions, DriverStatus, Receipt, Role,
    application::{
        ApplicationHandle, ApplicationLimits, ApplicationOwner, ApplicationResult,
        ApplicationStatus, ClosedApplicationOwner,
    },
};
use crate::{consensus::ConsensusIdentity, transport::TransportReport};
use request::{Answer, AttemptError, Intent, Work};

pub const MAX_READY_SEQUENCES: usize = 256;

#[derive(Debug, thiserror::Error)]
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
    #[error("ready sequence limit must be between 1 and {MAX_READY_SEQUENCES}")]
    InvalidRead,
    #[error(transparent)]
    Read(#[from] BrokerError),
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

#[derive(Clone, Debug)]
pub enum ReadQuery {
    BindEntity(EntityPath),
    ReadySequences { entity: EntityPath, limit: usize },
}

#[derive(Debug, Eq, PartialEq)]
pub enum ReadValue {
    Binding(EntityBinding),
    ReadySequences(Vec<SequenceNumber>),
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
        Ok(Self::with_clock(owner, handle, clock))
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

/// One immutable namespace/group and exactly its three bound replicas. A
/// router never discovers, updates or provisions placement.
#[derive(Clone)]
pub struct PrimaryRouter {
    placement: ConsensusIdentity,
    replicas: [PrimaryReplica; 3],
    ingress: usize,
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
            replicas,
            ingress,
        })
    }

    pub async fn propose(
        &self,
        namespace: &NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        self.check_namespace(namespace)?;
        self.mutate(Intent::Named(entity, kind), deadline).await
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
        if let ReadQuery::ReadySequences { limit, .. } = &query
            && !(1..=MAX_READY_SEQUENCES).contains(limit)
        {
            return Err(PrimaryError::InvalidRead);
        }
        match self.route(Work::Read(query), deadline).await? {
            Answer::Read(result) => Ok(result),
            Answer::Admitted(_) => unreachable!("read request produced a mutation receipt"),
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
            return Err(PrimaryError::Unavailable);
        }
        let work = Work::Mutate(intent.encode(self.placement.namespace())?);
        let Answer::Admitted(mut receipt) = self.route(work, deadline).await? else {
            unreachable!("mutation request produced a read result");
        };
        timeout_at(deadline, receipt.wait())
            .await
            .map_err(|_| PrimaryError::Unknown)?
            .map_err(|_| PrimaryError::Unknown)
    }

    async fn route(&self, work: Work, deadline: Instant) -> Result<Answer, PrimaryError> {
        let ingress = self.replicas[self.ingress].driver_status();
        let mut route = [0, 1, 2];
        route.sort_by_cached_key(|&i| {
            let replica = &self.replicas[i];
            let status = replica.driver_status();
            // Diagnostics order bounded attempts ONLY. The destination checks
            // its actual role/term and runs the owner-side quorum barrier.
            (
                status.retired,
                status.role != Role::Leader,
                std::cmp::Reverse(status.term),
                replica.0.local() != ingress.leader_id,
                i != self.ingress,
            )
        });
        for i in route {
            if Instant::now() >= deadline {
                break;
            }
            let replica = &self.replicas[i];
            let status = replica.driver_status();
            if status.retired {
                continue;
            }
            match request::attempt(&replica.0, work.clone(), status.term, deadline).await {
                Ok(answer) => return Ok(answer),
                Err(AttemptError::Reroute) => {}
                Err(AttemptError::Terminal(error)) => return Err(error),
            }
        }
        Err(PrimaryError::Unavailable)
    }
}
