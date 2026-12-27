//! One-hop ordinary requests over development loopback or voter mTLS.

mod link;
#[cfg(any(test, feature = "protected-peer-fixture"))]
mod protected;
mod voter;
mod wire;

pub use voter::{OrdinaryVoterError, PreparedOrdinaryVoter};

use std::{
    collections::BTreeSet,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use domain::{CommandKind, ReceiveMode};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, timeout_at},
};
use tracing::{Instrument, Span, debug};

use super::{
    AttemptError, PrimaryError, PrimaryReplica, PrimaryRouter, QueueCreateTrace, Reply, Role,
    Target, Work, attempt_local,
};
use crate::consensus::ConsensusIdentity;
#[cfg(feature = "consensus-driver-testkit")]
use crate::consensus::driver::testing::NetworkControl;
use crate::transport::{RaftTls, VoterPlacement};

const MAGIC: &[u8; 8] = b"SWLOCAL1";
const TLS_MAGIC: &[u8; 8] = b"SWVOTER1";
pub const ORDINARY_FORWARD_ALPN: &[u8] = b"switchyard-ordinary-forward/1";
const MAX_EXCHANGES: usize = 4;
const MAX_BUDGET: Duration = Duration::from_secs(5);
const READY: u8 = 1;
const REFUSE: u8 = 2;
const HELLO_BYTES: usize = 8 + 32 + 2 * 8;

#[cfg(all(
    feature = "consensus-driver-testkit",
    target_os = "linux",
    debug_assertions
))]
fn native_fixture_create(work: &Work) -> Option<&'static str> {
    let Work::Mutate(bytes) = work else {
        return None;
    };
    let proposal = domain::DurableProposal::decode(bytes).ok()?;
    let command = proposal.command();
    if command.namespace.as_str() != "tenant"
        || !matches!(command.kind, CommandKind::CreateQueue { .. })
    {
        return None;
    }
    match command.entity.as_str() {
        "native-lost-reply" => Some("native-lost-reply"),
        "native-cancelled-create" => Some("native-cancelled-create"),
        _ => None,
    }
}

#[cfg(feature = "consensus-driver-testkit")]
pub(super) fn trace(voter: u64, event: &str, detail: impl std::fmt::Display) {
    if std::env::var_os("SWITCHYARD_TRACE_FORWARDING").is_some() {
        eprintln!(
            "forwarding voter={voter} {:?} {event}: {detail}",
            Instant::now()
        );
    }
}

#[cfg(feature = "consensus-driver-testkit")]
fn trace_link(voter: u64, stream: &link::Link, event: &str, detail: impl std::fmt::Display) {
    if std::env::var_os("SWITCHYARD_TRACE_FORWARDING").is_some() {
        trace(
            voter,
            event,
            format_args!("{:?} -> {:?}; {detail}", stream.local, stream.peer),
        );
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ForwardError {
    #[error("forwarding placement, profile or endpoints do not match")]
    Placement,
    #[error("ordinary forwarding requires valid voter TLS credentials and ALPN")]
    Tls,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// The addresses are in the immutable placement's sorted voter-ID order.
/// They are separate from the Raft endpoints and bound to the request fingerprint.
/// `new` is strictly local; `new_tls` requires a matching TLS Raft owner.
#[derive(Clone)]
pub struct ForwardPlacement {
    identity: ConsensusIdentity,
    addresses: [SocketAddr; 3],
    fingerprint: [u8; 32],
    tls: Option<RaftTls>,
}

impl ForwardPlacement {
    pub fn new(
        identity: ConsensusIdentity,
        addresses: [SocketAddr; 3],
    ) -> Result<Self, ForwardError> {
        let mut distinct = BTreeSet::new();
        if addresses.iter().any(|address| {
            !loopback(address)
                || address.port() == 0
                || !distinct.insert(*address)
                || identity
                    .voters()
                    .iter()
                    .any(|voter| voter.endpoint == *address)
        }) || identity
            .voters()
            .iter()
            .any(|voter| !loopback(&voter.endpoint))
        {
            return Err(ForwardError::Placement);
        }
        let mut hash = Sha256::new();
        hash.update(MAGIC);
        hash.update(identity.fingerprint());
        for address in addresses {
            // Validated IPv4; the explicit bytes avoid address-string ambiguity.
            let SocketAddr::V4(address) = address else {
                return Err(ForwardError::Placement);
            };
            hash.update(address.ip().octets());
            hash.update(address.port().to_be_bytes());
        }
        Ok(Self {
            identity,
            addresses,
            fingerprint: hash.finalize().into(),
            tls: None,
        })
    }

    /// Use the Raft voter's identity map with independently prepared forwarding
    /// credentials. The same sorted voter order applies to both endpoint sets.
    pub fn new_tls(
        placement: VoterPlacement,
        addresses: [SocketAddr; 3],
        server: auth::workload::PreparedWorkloadTls,
        client: auth::policy_admin::transport::PreparedForwardClientTls,
    ) -> Result<Self, ForwardError> {
        let fingerprint = Self::tls_fingerprint(&placement, addresses, TLS_MAGIC)?;
        let identity = placement.identity().clone();
        let tls = RaftTls::new(placement, server, client).map_err(|_| ForwardError::Tls)?;
        Ok(Self {
            identity,
            addresses,
            fingerprint,
            tls: Some(tls),
        })
    }

    /// Check the two peer socket sets without preparing credentials or binding.
    pub fn validate_tls_endpoints(
        identity: &ConsensusIdentity,
        addresses: [SocketAddr; 3],
    ) -> Result<(), ForwardError> {
        let mut distinct = BTreeSet::new();
        for voter in identity.voters() {
            let ip = voter.endpoint.ip();
            if ip != ip.to_canonical() || !distinct.insert((ip, voter.endpoint.port())) {
                return Err(ForwardError::Placement);
            }
        }
        for address in addresses {
            let ip = address.ip().to_canonical();
            let key = (ip, address.port());
            if address.port() == 0
                || ip.is_unspecified()
                || ip.is_multicast()
                || ip != address.ip()
                || matches!(address, SocketAddr::V6(v6) if v6.flowinfo() != 0)
                || !distinct.insert(key)
            {
                return Err(ForwardError::Placement);
            }
        }
        Ok(())
    }

    pub(in crate::consensus::driver) fn tls_fingerprint(
        placement: &VoterPlacement,
        addresses: [SocketAddr; 3],
        protocol: &[u8],
    ) -> Result<[u8; 32], ForwardError> {
        let identity = placement.identity();
        Self::validate_tls_endpoints(identity, addresses)?;
        let mut hash = Sha256::new();
        hash.update(protocol);
        hash.update(identity.fingerprint());
        for (voter, address) in identity.voters().iter().zip(addresses) {
            let trust = placement
                .voter(voter.id)
                .map_err(|_| ForwardError::Placement)?;
            let endpoint = address.to_string();
            for field in [&endpoint, &trust.server_dns, &trust.principal] {
                hash.update((field.len() as u64).to_be_bytes());
                hash.update(field.as_bytes());
            }
        }
        Ok(hash.finalize().into())
    }

    /// Reserve the actual forwarding socket before opening a fresh replica
    /// store. The same socket is transferred to the owner by `attach`.
    pub async fn bind(self, local: u64) -> Result<ForwardListener, ForwardError> {
        let address = self.validate_local(local).await?;
        let listener = TcpListener::bind(address).await?;
        Ok(ForwardListener {
            placement: self,
            listener,
            local,
        })
    }

    async fn validate_local(&self, local: u64) -> Result<SocketAddr, ForwardError> {
        let slot = self
            .identity
            .voters()
            .iter()
            .position(|voter| voter.id == local)
            .ok_or(ForwardError::Placement)?;
        if let Some(tls) = &self.tls {
            tls.validate_local(local, ORDINARY_FORWARD_ALPN, Instant::now() + MAX_BUDGET)
                .await
                .map_err(|_| ForwardError::Tls)?;
        }
        Ok(self.addresses[slot])
    }

    fn hello(&self, source: u64, target: u64) -> [u8; HELLO_BYTES] {
        let mut hello = [0; HELLO_BYTES];
        hello[..8].copy_from_slice(if self.tls.is_some() { TLS_MAGIC } else { MAGIC });
        hello[8..40].copy_from_slice(&self.fingerprint);
        hello[40..48].copy_from_slice(&source.to_be_bytes());
        hello[48..].copy_from_slice(&target.to_be_bytes());
        hello
    }

    fn accepts(&self, hello: &[u8; HELLO_BYTES], target: u64, authenticated: Option<u64>) -> bool {
        self.identity.voters().iter().any(|source| {
            source.id != target
                && authenticated == self.tls.as_ref().map(|_| source.id)
                && self.hello(source.id, target) == *hello
        })
    }
}

fn loopback(address: &SocketAddr) -> bool {
    matches!(address, SocketAddr::V4(address) if address.ip().is_loopback())
}

pub(super) fn check_command(kind: &CommandKind) -> Result<(), PrimaryError> {
    match kind {
        CommandKind::BeginEntityRetirement | CommandKind::ContinueEntityRetirement { .. } => {
            Err(domain::DurableProposalError::InvalidAuthority.into())
        }
        // A delivery response can exceed the bounded reply frame. Direct
        // deletion would then lose the messages even on a healthy connection.
        CommandKind::Receive {
            mode: ReceiveMode::ReceiveAndDelete,
            ..
        }
        | CommandKind::ReceiveDeferred {
            mode: ReceiveMode::ReceiveAndDelete,
            ..
        } => Err(PrimaryError::UnstagedReceiveDelete),
        _ => Ok(()),
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ForwardReport {
    pub joined: usize,
    pub failed: usize,
    pub panicked: usize,
}

/// Owns the original listener and all admitted tasks. Canceling `serve` or
/// `finish` preserves task custody. Drain it before retiring the local primary.
#[must_use = "retain and finish the original forwarding owner"]
pub struct ForwardOwner {
    listener: Option<TcpListener>,
    replica: PrimaryReplica,
    placement: ForwardPlacement,
    tasks: JoinSet<io::Result<()>>,
    outbound: Arc<Semaphore>,
    stop: watch::Sender<()>,
    report: ForwardReport,
    #[cfg(feature = "consensus-driver-testkit")]
    lose_mutation_reply: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "consensus-driver-testkit")]
    mutation_forwards: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(feature = "consensus-driver-testkit")]
    partition: Option<NetworkControl>,
}

/// The bound listener owns no replica or store until explicitly attached.
#[must_use = "attach the bound forwarding listener to its replica"]
pub struct ForwardListener {
    placement: ForwardPlacement,
    listener: TcpListener,
    local: u64,
}

impl ForwardListener {
    pub fn attach(
        self,
        replica: PrimaryReplica,
    ) -> Result<(ForwardOwner, PrimaryRouter), ForwardError> {
        self.attach_inner(
            replica,
            #[cfg(feature = "consensus-driver-testkit")]
            None,
        )
    }

    #[cfg(feature = "consensus-driver-testkit")]
    pub fn attach_partition(
        self,
        replica: PrimaryReplica,
        partition: NetworkControl,
    ) -> Result<(ForwardOwner, PrimaryRouter), ForwardError> {
        self.attach_inner(replica, Some(partition))
    }

    fn attach_inner(
        self,
        replica: PrimaryReplica,
        #[cfg(feature = "consensus-driver-testkit")] partition: Option<NetworkControl>,
    ) -> Result<(ForwardOwner, PrimaryRouter), ForwardError> {
        let Self {
            placement,
            listener,
            local,
        } = self;
        if replica.0.local() != local
            || replica.0.identity() != &placement.identity
            || replica.1.as_deref() != placement.tls.as_ref().map(RaftTls::placement)
        {
            return Err(ForwardError::Placement);
        }
        let outbound = Arc::new(Semaphore::new(MAX_EXCHANGES));
        let (stop, stopped) = watch::channel(());
        #[cfg(feature = "consensus-driver-testkit")]
        let mutation_forwards = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let router = PrimaryRouter {
            placement: placement.identity.clone(),
            target: Target::Loopback(ForwardRouter {
                placement: Arc::new(placement.clone()),
                replica: replica.clone(),
                slots: outbound.clone(),
                stopped,
                losses: Arc::default(),
                clock_refusals: Arc::default(),
                refused: Arc::default(),
                #[cfg(feature = "consensus-driver-testkit")]
                mutation_forwards: mutation_forwards.clone(),
                #[cfg(feature = "consensus-driver-testkit")]
                partition: partition.clone(),
            }),
        };
        Ok((
            ForwardOwner {
                listener: Some(listener),
                replica,
                placement,
                tasks: JoinSet::new(),
                outbound,
                stop,
                report: ForwardReport::default(),
                #[cfg(feature = "consensus-driver-testkit")]
                lose_mutation_reply: Arc::default(),
                #[cfg(feature = "consensus-driver-testkit")]
                mutation_forwards,
                #[cfg(feature = "consensus-driver-testkit")]
                partition,
            },
            router,
        ))
    }
}

impl ForwardOwner {
    pub async fn bind(
        placement: ForwardPlacement,
        replica: PrimaryReplica,
    ) -> Result<(Self, PrimaryRouter), ForwardError> {
        if replica.0.identity() != &placement.identity {
            return Err(ForwardError::Placement);
        }
        placement.bind(replica.0.local()).await?.attach(replica)
    }

    /// Fault fixture only: close the socket after the next live mutation
    /// receipt, leaving the committed operation entirely untouched.
    #[cfg(feature = "consensus-driver-testkit")]
    pub fn mutation_reply_loss(&self) -> impl Fn() + use<> {
        let flag = self.lose_mutation_reply.clone();
        move || flag.store(true, std::sync::atomic::Ordering::Release)
    }

    /// Fixture witness: actual outbound mutation handoffs, not applied entries.
    #[cfg(feature = "consensus-driver-testkit")]
    pub fn mutation_forward_count(&self) -> impl Fn() -> usize + use<> {
        let count = self.mutation_forwards.clone();
        move || count.load(std::sync::atomic::Ordering::Acquire)
    }

    pub async fn serve(&mut self) -> io::Result<()> {
        while let Some(listener) = &self.listener {
            tokio::select! {
                joined = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    if let Some(joined) = joined {
                        self.joined(joined);
                    }
                }
                accepted = listener.accept(), if self.tasks.len() < MAX_EXCHANGES => {
                    let (stream, peer) = accepted?;
                    if self.placement.tls.is_some() || loopback(&peer) {
                        let placement = self.placement.clone();
                        let mut stopped = self.stop.subscribe();
                        let replica = self.replica.clone();
                        #[cfg(feature = "consensus-driver-testkit")]
                        let lose_mutation_reply = self.lose_mutation_reply.clone();
                        #[cfg(feature = "consensus-driver-testkit")]
                        let partition = self.partition.clone();
                        self.tasks.spawn(async move {
                            let authenticated = placement.tls.is_some();
                            let exchange = incoming(
                                stream, placement, replica,
                                #[cfg(feature = "consensus-driver-testkit")]
                                lose_mutation_reply,
                                #[cfg(feature = "consensus-driver-testkit")]
                                partition,
                            );
                            tokio::select! {
                                biased;
                                _ = stopped.changed(), if authenticated => Ok(()),
                                result = exchange => result,
                            }
                        });
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn finish(&mut self) -> ForwardReport {
        self.listener.take();
        self.outbound.close();
        self.stop.send_replace(());
        while let Some(joined) = self.tasks.join_next().await {
            self.joined(joined);
        }
        self.report
    }

    fn joined(&mut self, result: Result<io::Result<()>, tokio::task::JoinError>) {
        self.report.joined += 1;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(_)) => self.report.failed += 1,
            Err(_) => self.report.panicked += 1,
        }
    }
}

impl Drop for ForwardOwner {
    fn drop(&mut self) {
        self.outbound.close();
    }
}

#[derive(Clone)]
pub(super) struct ForwardRouter {
    placement: Arc<ForwardPlacement>,
    replica: PrimaryReplica,
    slots: Arc<Semaphore>,
    stopped: watch::Receiver<()>,
    losses: Arc<AtomicU64>,
    clock_refusals: Arc<AtomicU64>,
    refused: Arc<AtomicU64>,
    #[cfg(feature = "consensus-driver-testkit")]
    mutation_forwards: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(feature = "consensus-driver-testkit")]
    partition: Option<NetworkControl>,
}

/// Cached ingress facts can veto a barrier but cannot establish one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ingress {
    pub storage_uncertain: bool,
    pub generation: u64,
    pub local: u64,
    pub term: u64,
    pub leader: u64,
    pub role: Role,
    pub retired: bool,
    pub losses: u64,
    pub clock_refusals: u64,
    /// Only caller submissions refused at try_acquire, before any handoff.
    pub pre_admission_full: u64,
    pub free_slots: usize,
}

/// Identity only; a timer handle cannot retain a voter or acquire a credit.
#[derive(Clone, Debug)]
pub struct IngressToken(std::sync::Weak<Semaphore>);

impl PrimaryRouter {
    pub fn ingress_token(&self) -> Option<IngressToken> {
        match &self.target {
            Target::Loopback(router) => Some(IngressToken(Arc::downgrade(&router.slots))),
            _ => None,
        }
    }

    pub fn owns_ingress(&self, token: &IngressToken) -> bool {
        self.ingress_token()
            .is_some_and(|own| own.0.ptr_eq(&token.0))
    }

    pub fn ingress(&self) -> Option<Ingress> {
        let Target::Loopback(router) = &self.target else {
            return None;
        };
        let status = router.replica.driver_status();
        let application = router.replica.status();
        Some(Ingress {
            storage_uncertain: status.storage_uncertain || application.uncertain,
            generation: status.route_generation,
            local: router.replica.0.local(),
            term: status.term,
            leader: status.leader_id,
            role: status.role,
            retired: status.retired
                || application.retired
                || application.uncertain
                || status.finished
                || status.storage_uncertain
                || status.failure.is_some()
                || router.slots.is_closed(),
            losses: router.losses.load(Ordering::Acquire),
            clock_refusals: router.clock_refusals.load(Ordering::Acquire),
            pre_admission_full: router.refused.load(Ordering::Relaxed),
            free_slots: router.slots.available_permits(),
        })
    }

    /// Only the ordinary fixed-group route supports metadata probes.
    pub async fn observe_barrier(&self, deadline: Instant) -> Result<super::Barrier, PrimaryError> {
        let Target::Loopback(router) = &self.target else {
            return Err(PrimaryError::Unavailable);
        };
        match router.route(Work::Observe, deadline).await? {
            Reply::Observation(sample) => Ok(sample),
            _ => Err(PrimaryError::Unavailable),
        }
    }
}

impl ForwardRouter {
    pub(super) async fn route(&self, work: Work, deadline: Instant) -> Result<Reply, PrimaryError> {
        let result = self.dispatch(work, deadline).await;
        if matches!(result, Err(PrimaryError::ClockRegression { .. })) {
            // Fence even an in-flight positive probe without invalidating reads.
            self.clock_refusals.fetch_add(1, Ordering::AcqRel);
        }
        if matches!(
            result,
            Err(PrimaryError::Unavailable | PrimaryError::Unknown)
        ) {
            // A failed route invalidates cached evidence, not the outcome of
            // any caller. Also fence probes already in flight on sibling clones.
            self.losses.fetch_add(1, Ordering::AcqRel);
        }
        result
    }

    async fn dispatch(&self, work: Work, deadline: Instant) -> Result<Reply, PrimaryError> {
        let trace = !crate::consensus::driver::receipt_span().is_disabled();
        let _slot = self
            .slots
            .try_acquire()
            .map_err(|error| {
                if matches!(error, tokio::sync::TryAcquireError::NoPermits)
                    && !matches!(work, Work::Observe)
                {
                    // This exact branch permits caller backoff. Never derive
                    // retry advice from a generic Unavailable or Unknown.
                    self.refused.fetch_add(1, Ordering::Relaxed);
                }
                if trace {
                    debug!(target: "switchyard_receipt", voter = self.replica.0.local(), "no ingress forwarding slot");
                }
                PrimaryError::Unavailable
            })?;
        let now = Instant::now();
        let deadline = deadline.min(now + MAX_BUDGET);
        if deadline <= now {
            if trace {
                debug!(target: "switchyard_receipt", voter = self.replica.0.local(), "ingress deadline expired before candidate selection");
            }
            return Err(PrimaryError::Unavailable);
        }
        let ingress = self.replica.0.local();
        let status = self.replica.driver_status();
        if self.placement.tls.is_some() {
            let application = self.replica.status();
            if status.retired
                || status.finished
                || status.storage_uncertain
                || status.failure.is_some()
                || application.retired
                || application.uncertain
            {
                return Err(PrimaryError::Unavailable);
            }
        }
        if trace {
            debug!(target: "switchyard_receipt", voter = ingress, role = ?status.role,
                term = status.term, leader = status.leader_id, commit = status.observed_commit,
                applied = status.applied, ?deadline, "ingress routing");
        }
        let mut order = [0, 1, 2];
        order.sort_by_key(|&slot| {
            let id = self.placement.identity.voters()[slot].id;
            (
                id != ingress || status.role != Role::Leader,
                id != status.leader_id,
                id != ingress,
            )
        });
        let bytes = wire::encode(&wire::Request::from_work(&work), wire::REQUEST_BYTES)
            .map_err(|_| PrimaryError::InvalidRead)?;
        for slot in order {
            let now = Instant::now();
            if now >= deadline {
                if trace {
                    debug!(target: "switchyard_receipt", "ingress deadline expired before next candidate");
                }
                return Err(PrimaryError::Unavailable);
            }
            let id = self.placement.identity.voters()[slot].id;
            if trace {
                debug!(target: "switchyard_receipt", target = id, local = id == ingress,
                    remaining = ?(deadline - now), "ingress selected candidate");
            }
            let outcome = if id == ingress {
                attempt_local(&self.replica, work.clone(), deadline).await
            } else {
                self.forward(&work, &bytes, slot, deadline).await
            };
            match outcome {
                Ok(Reply::Observation(sample)) if sample.owner != id => {
                    return Err(PrimaryError::Unavailable);
                }
                Ok(reply) => return Ok(reply),
                Err(AttemptError::Reroute) => {
                    if id == status.leader_id {
                        self.losses.fetch_add(1, Ordering::AcqRel);
                    }
                    if trace {
                        debug!(target: "switchyard_receipt", target = id, "ingress candidate rerouted");
                    }
                }
                Err(AttemptError::Terminal(error)) => {
                    if trace {
                        debug!(target: "switchyard_receipt", target = id, %error, "ingress candidate terminal");
                    }
                    return Err(error);
                }
            }
        }
        if trace {
            debug!(target: "switchyard_receipt", "ingress candidates exhausted");
        }
        Err(PrimaryError::Unavailable)
    }

    async fn forward(
        &self,
        work: &Work,
        bytes: &[u8],
        slot: usize,
        deadline: Instant,
    ) -> Result<Reply, AttemptError> {
        let target = self.placement.identity.voters()[slot].id;
        #[cfg(feature = "consensus-driver-testkit")]
        if self
            .partition
            .as_ref()
            .is_some_and(|links| links.blocked(target))
        {
            return Err(AttemptError::Reroute);
        }
        let hello = self.placement.hello(self.replica.0.local(), target);
        let receipt = crate::consensus::driver::receipt_span();
        let mut stopped = self.stopped.clone();
        let handshake = async {
            let mut stream = self.placement.connect(slot, deadline).await?;
            stream.io.write_all(&hello).await?;
            stream.io.flush().await?;
            match stream.io.read_u8().await? {
                READY if stream.io.live() => Ok(stream),
                _ => Err(io::Error::from(io::ErrorKind::ConnectionRefused)),
            }
        };
        let mut stream = tokio::select! {
            biased;
            _ = stopped.changed(), if self.placement.tls.is_some() => return Err(AttemptError::Terminal(PrimaryError::Unavailable)),
            result = timeout_at(deadline, handshake) => result,
        }
        .map_err(|_| {
            if !receipt.is_disabled() {
                debug!(target: "switchyard_receipt", target, "forwarding deadline before READY");
            }
            AttemptError::Terminal(PrimaryError::Unavailable)
        })?
        .map_err(|error| {
            if !receipt.is_disabled() {
                debug!(target: "switchyard_receipt", target, kind = ?error.kind(),
                    "forwarding refused or closed before READY");
            }
            AttemptError::Reroute
        })?;

        let remaining = u64::try_from(
            deadline
                .saturating_duration_since(Instant::now())
                .min(MAX_BUDGET)
                .as_nanos(),
        )
        .unwrap_or(u64::MAX);
        if remaining == 0 {
            if !receipt.is_disabled() {
                debug!(target: "switchyard_receipt", target, "ingress deadline expired after READY before handoff");
            }
            return Err(AttemptError::Terminal(PrimaryError::Unavailable));
        }
        if !receipt.is_disabled() {
            debug!(target: "switchyard_receipt", target, ingress = ?stream.local,
                owner = ?stream.peer, remaining_ns = remaining, "forwarding handoff");
        }
        #[cfg(feature = "consensus-driver-testkit")]
        trace_link(
            self.replica.0.local(),
            &stream,
            "READY received",
            format_args!("{remaining} ns left"),
        );
        // Bytes after READY may enter the authoritative owner. From here only
        // an intact explicit pre-admission reply can allow another attempt.
        let ambiguous = || {
            AttemptError::Terminal(match work {
                Work::Read(_) | Work::Observe => PrimaryError::Unavailable,
                Work::Mutate(_) => PrimaryError::Unknown,
            })
        };
        #[cfg(all(
            feature = "consensus-driver-testkit",
            target_os = "linux",
            debug_assertions
        ))]
        let fixture = self
            .partition
            .as_ref()
            .and_then(|_| native_fixture_create(work));
        let exchange = async {
            #[cfg(feature = "consensus-driver-testkit")]
            if matches!(work, Work::Mutate(_)) {
                self.mutation_forwards
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            #[cfg(all(
                feature = "consensus-driver-testkit",
                target_os = "linux",
                debug_assertions
            ))]
            if let Some(fixture) = fixture {
                debug!(target: "switchyard_native_boundary", event = "forwarded_request",
                    fixture, ingress = self.replica.0.local(), owner = target);
            }
            stream.io.write_u64(remaining).await?;
            wire::send(&mut stream.io, bytes).await?;
            if !receipt.is_disabled() {
                debug!(target: "switchyard_receipt", target, "forwarded request written");
            }
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(
                self.replica.0.local(),
                &stream,
                "request frame written",
                bytes.len(),
            );
            let reply = wire::receive(&mut stream.io, wire::REPLY_BYTES).await;
            #[cfg(all(
                feature = "consensus-driver-testkit",
                target_os = "linux",
                debug_assertions
            ))]
            if fixture == Some("native-lost-reply")
                && let Err(error) = &reply
                && matches!(
                    error.kind(),
                    io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                )
            {
                debug!(target: "switchyard_native_boundary", event = "forwarded_reply_closed",
                    ingress = self.replica.0.local(), owner = target, kind = ?error.kind());
            }
            reply
        };
        let response: wire::Response = tokio::select! {
            biased;
            _ = stopped.changed(), if self.placement.tls.is_some() => return Err(ambiguous()),
            result = timeout_at(deadline, exchange) => result,
        }
        .map_err(|_error| {
            if !receipt.is_disabled() {
                debug!(target: "switchyard_receipt", "ingress reply deadline");
            }
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(self.replica.0.local(), &stream, "exchange deadline", _error);
            ambiguous()
        })?
        .map_err(|_error| {
            if !receipt.is_disabled() {
                debug!(target: "switchyard_receipt", kind = ?_error.kind(),
                    "ingress reply I/O or decode failure");
            }
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(
                self.replica.0.local(),
                &stream,
                "exchange IO or reply decode failure",
                _error,
            );
            ambiguous()
        })?;
        if !stream.io.live() || Instant::now() >= deadline {
            return Err(ambiguous());
        }
        #[cfg(feature = "consensus-driver-testkit")]
        trace_link(
            self.replica.0.local(),
            &stream,
            "typed reply received",
            response.kind(),
        );
        let reply_kind = (!receipt.is_disabled()).then(|| response.kind());
        let result = response.into_result(work, self.placement.identity.namespace());
        #[cfg(feature = "consensus-publication-observation")]
        if let Ok(Reply::Mutation(value)) = &result
            && matches!(
                &value.outcome,
                domain::IndexedApplyOutcome::Applied(domain::CommandOutcome::QueueCreated)
            )
            && super::super::publication_observation::record()
        {
            debug!(target: "switchyard_publication", event = "forwarded_reply",
                voter = self.replica.0.local(), peer = target, term = value.term,
                index = value.raft_index, ordinal = value.application_ordinal);
        }
        if !receipt.is_disabled() {
            if let Ok(Reply::Mutation(value)) = &result {
                debug!(target: "switchyard_receipt", term = value.term, index = value.raft_index,
                    ordinal = value.application_ordinal, "ingress received indexed reply");
            } else {
                debug!(target: "switchyard_receipt", target, ?reply_kind, "ingress received terminal reply");
            }
        }
        result
    }
}

async fn incoming(
    tcp: TcpStream,
    placement: ForwardPlacement,
    replica: PrimaryReplica,
    #[cfg(feature = "consensus-driver-testkit")] lose_mutation_reply: Arc<
        std::sync::atomic::AtomicBool,
    >,
    #[cfg(feature = "consensus-driver-testkit")] partition: Option<NetworkControl>,
) -> io::Result<()> {
    let arrival = Instant::now();
    let read_deadline = arrival + MAX_BUDGET;
    let (mut stream, authenticated) =
        bounded(read_deadline, placement.accept(tcp, read_deadline)).await?;
    #[cfg(all(
        feature = "consensus-driver-testkit",
        target_os = "linux",
        debug_assertions
    ))]
    let mut fixture_peer = None;
    let Some((request, deadline)) = bounded(read_deadline, async {
        let mut hello = [0; HELLO_BYTES];
        stream.io.read_exact(&mut hello).await?;
        if !stream.io.live() || !placement.accepts(&hello, replica.0.local(), authenticated) {
            stream.io.write_u8(REFUSE).await?;
            stream.io.flush().await?;
            return Ok(None);
        }
        #[cfg(feature = "consensus-driver-testkit")]
        if let Some(links) = &partition {
            let peer = u64::from_be_bytes(hello[40..48].try_into().expect("hello source"));
            if links.blocked(peer) {
                stream.io.write_u8(REFUSE).await?;
                stream.io.flush().await?;
                return Ok(None);
            }
            #[cfg(all(target_os = "linux", debug_assertions))]
            {
                fixture_peer = Some(peer);
            }
        }
        // Capture the receiver's monotonic instant *before* telling ingress to
        // sample what remains. Adding that budget here can only shorten the
        // original deadline, never reset it or require cross-process clock epochs.
        let sent = Instant::now();
        stream.io.write_u8(READY).await?;
        stream.io.flush().await?;
        #[cfg(feature = "consensus-driver-testkit")]
        trace_link(replica.0.local(), &stream, "READY written", "");
        let budget = Duration::from_nanos(stream.io.read_u64().await?);
        if budget.is_zero() || budget > MAX_BUDGET {
            return Err(io::Error::from(io::ErrorKind::InvalidData));
        }
        let deadline = (sent + budget).min(read_deadline);
        if Instant::now() >= deadline {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        let request = bounded(deadline, wire::receive(&mut stream.io, wire::REQUEST_BYTES)).await?;
        #[cfg(feature = "consensus-driver-testkit")]
        trace_link(
            replica.0.local(),
            &stream,
            "request frame decoded",
            format_args!(
                "remaining {:?}",
                deadline.saturating_duration_since(Instant::now())
            ),
        );
        Ok(Some((request, deadline)))
    })
    .await
    .inspect_err(|_error| {
        #[cfg(feature = "consensus-driver-testkit")]
        trace_link(replica.0.local(), &stream, "inbound frame failure", _error);
    })?
    else {
        return Ok(());
    };
    let expected_placement = domain::TransactionPlacement::new(
        placement.identity.namespace().clone(),
        placement.identity.fingerprint(),
    );
    let mut receipt = Span::none();
    #[cfg(all(
        feature = "consensus-driver-testkit",
        target_os = "linux",
        debug_assertions
    ))]
    let mut native_create_peer = None;
    let (result, failed) = match wire::Request::into_work(request, &expected_placement) {
        Ok((work, trace)) => {
            #[cfg(all(
                feature = "consensus-driver-testkit",
                target_os = "linux",
                debug_assertions
            ))]
            if fixture_peer.is_some() && native_fixture_create(&work) == Some("native-lost-reply") {
                native_create_peer = fixture_peer;
            }
            receipt = match trace {
                wire::ReceiptTrace::None => Span::none(),
                wire::ReceiptTrace::Receive => tracing::debug_span!(
                    target: "switchyard_receipt", "forwarded_receive",
                    voter = replica.0.local(), ingress = ?stream.peer,
                    owner = ?stream.local
                ),
                wire::ReceiptTrace::QueueCreate(QueueCreateTrace::Session) => tracing::debug_span!(
                    target: "switchyard_receipt", "forwarded_session_queue_create",
                    voter = replica.0.local(), ingress = ?stream.peer,
                    owner = ?stream.local
                ),
                #[cfg(feature = "consensus-publication-observation")]
                wire::ReceiptTrace::QueueCreate(QueueCreateTrace::Publication) => {
                    tracing::debug_span!(target: "switchyard_receipt", "forwarded_publication_queue_create")
                }
            };
            let failed = match work {
                Work::Read(_) | Work::Observe => PrimaryError::Unavailable,
                Work::Mutate(_) => PrimaryError::Unknown,
            };
            let result = if Instant::now() >= deadline || !stream.io.live() {
                if !receipt.is_disabled() {
                    receipt.in_scope(|| {
                        debug!(
                            target: "switchyard_receipt",
                            "forwarded deadline expired before primary admission"
                        );
                    });
                }
                Err(AttemptError::Terminal(PrimaryError::Unavailable))
            } else {
                tokio::select! {
                    biased;
                    // FIN/extra bytes cancel the borrower, never an original
                    // already protected by the primary's admission gate.
                    _ = stream.io.read_u8() => {
                        if !receipt.is_disabled() {
                            receipt.in_scope(|| debug!(target: "switchyard_receipt", "forwarding borrower closed before reply"));
                        }
                        #[cfg(feature = "consensus-driver-testkit")]
                        trace_link(replica.0.local(), &stream, "borrower disconnected before reply", "");
                        return Ok(());
                    }
                    result = attempt_local(&replica, work, deadline).instrument(receipt.clone()) => result,
                }
            };
            (result, failed)
        }
        Err(error) => (
            Err(AttemptError::Terminal(error)),
            PrimaryError::InvalidRead,
        ),
    };
    #[cfg(all(
        feature = "consensus-driver-testkit",
        target_os = "linux",
        debug_assertions
    ))]
    if let Some(peer) = native_create_peer
        && let Ok(Reply::Mutation(applied)) = &result
        && matches!(
            &applied.outcome,
            domain::IndexedApplyOutcome::Applied(domain::CommandOutcome::QueueCreated)
        )
        && partition
            .as_ref()
            .is_some_and(|links| links.take_native_create_reply_loss(peer))
    {
        debug!(target: "switchyard_native_boundary", event = "reply_dropped",
            owner = replica.0.local(), ingress = peer, term = applied.term,
            index = applied.raft_index, ordinal = applied.application_ordinal);
        return Ok(());
    }
    #[cfg(feature = "consensus-driver-testkit")]
    if matches!(result, Ok(Reply::Mutation(_)))
        && lose_mutation_reply.swap(false, std::sync::atomic::Ordering::AcqRel)
    {
        trace_link(
            replica.0.local(),
            &stream,
            "fixture drops applied reply",
            "",
        );
        return Ok(());
    }
    let encoded = wire::Response::from_result(result)
        .ok()
        .and_then(|response| {
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(
                replica.0.local(),
                &stream,
                "owner response",
                response.kind(),
            );
            wire::encode(&response, wire::REPLY_BYTES).ok()
        });
    let bytes = match encoded {
        Some(bytes) => bytes,
        None => {
            if !receipt.is_disabled() {
                receipt.in_scope(
                    || debug!(target: "switchyard_receipt", "owner reply encoding failed"),
                );
            }
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(
                replica.0.local(),
                &stream,
                "response encoding refused",
                &failed,
            );
            wire::encode(&wire::Response::Error(failed), wire::REPLY_BYTES)?
        }
    };
    let sent = bounded(deadline, wire::send(&mut stream.io, &bytes))
        .await
        .inspect(|()| {
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(
                replica.0.local(),
                &stream,
                "response frame written",
                bytes.len(),
            );
        })
        .inspect_err(|_error| {
            #[cfg(feature = "consensus-driver-testkit")]
            trace_link(replica.0.local(), &stream, "response write failed", _error);
        });
    if !receipt.is_disabled() {
        receipt.in_scope(|| {
            debug!(target: "switchyard_receipt", error_kind = ?sent.as_ref().err().map(io::Error::kind),
                "owner reply write completed");
        });
    }
    sent
}

async fn bounded<T>(deadline: Instant, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    if Instant::now() >= deadline {
        return Err(io::Error::from(io::ErrorKind::TimedOut));
    }
    timeout_at(deadline, work)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::Voter;
    use domain::NamespaceName;

    fn sample_identity() -> ConsensusIdentity {
        ConsensusIdentity::new(
            "fixture".into(),
            "group".into(),
            NamespaceName::new("tenant").unwrap(),
            [
                Voter {
                    id: 1,
                    endpoint: "127.0.0.1:41001".parse().unwrap(),
                },
                Voter {
                    id: 2,
                    endpoint: "127.0.0.1:41002".parse().unwrap(),
                },
                Voter {
                    id: 3,
                    endpoint: "127.0.0.1:41003".parse().unwrap(),
                },
            ],
        )
        .unwrap()
    }

    #[test]
    fn forward_placement_rejects_invalid_duplicate_and_colliding_endpoints() {
        let identity = sample_identity();
        let valid = [
            "127.0.0.1:42001".parse().unwrap(),
            "127.0.0.1:42002".parse().unwrap(),
            "127.0.0.1:42003".parse().unwrap(),
        ];
        assert!(ForwardPlacement::new(identity.clone(), valid).is_ok());

        // Duplicate forwarding endpoint.
        assert!(matches!(
            ForwardPlacement::new(identity.clone(), [valid[0], valid[0], valid[2]],),
            Err(ForwardError::Placement)
        ));
        // Port zero is rejected.
        assert!(matches!(
            ForwardPlacement::new(
                identity.clone(),
                ["127.0.0.1:0".parse().unwrap(), valid[1], valid[2]],
            ),
            Err(ForwardError::Placement)
        ));
        // Collision with Raft voter endpoint.
        assert!(matches!(
            ForwardPlacement::new(
                identity.clone(),
                [identity.voters()[0].endpoint, valid[1], valid[2]],
            ),
            Err(ForwardError::Placement)
        ));
        // Non-loopback forwarding endpoint.
        assert!(matches!(
            ForwardPlacement::new(
                identity,
                ["192.0.2.1:42001".parse().unwrap(), valid[1], valid[2]],
            ),
            Err(ForwardError::Placement)
        ));
    }

    #[tokio::test]
    async fn bounded_fails_closed_when_deadline_is_already_expired() {
        let expired = Instant::now();
        let error = bounded(expired, async { Ok::<_, io::Error>(()) })
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }
}
