//! Private mutual-TLS managed forwarding between fixed-group voters.
//!
//! Reuses `auth::workload::PreparedWorkloadTls` (mandatory mutual client
//! certificate authentication) on the receiving owner and
//! `auth::policy_admin::transport::PreparedForwardClientTls` on the dialing
//! ingress voter, binding both endpoints to the immutable placement and
//! per-voter SPIFFE identities.
//!
//! Deliberately separate from unauthenticated `SWLOCAL1` loopback forwarding.

mod wire;

use std::{
    collections::BTreeSet,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use auth::{
    policy_admin::{PolicyAdminError, transport::PreparedForwardClientTls},
    workload::PreparedWorkloadTls,
};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, timeout_at},
};

use super::{
    AttemptError, ManagedReply, PrimaryError, PrimaryReplica, PrimaryRouter, Role, Target,
    attempt_managed_local,
};
use crate::consensus::ConsensusIdentity;
use crate::consensus::driver::application::PolicyMutationOutcome;

// Only fixed stage names and placement IDs. Never format a request or error.
fn policy_stage(request: &WireRequest, peer: u64, stage: &'static str) {
    if matches!(request, WireRequest::PolicyMutation { .. }) {
        tracing::debug!(target: "switchyard_policy_forward", stage, peer);
    }
}

pub const MANAGED_FORWARD_ALPN: &[u8] = b"switchyard-managed-forward-v1";
const MAGIC: &[u8; 8] = b"SWMFWD1\0";
const HELLO_BYTES: usize = 8 + 32 + 2 * 8;
const MAX_EXCHANGES: usize = 8;
const MAX_BUDGET: Duration = Duration::from_secs(10);
const READY: u8 = 1;
const REFUSE: u8 = 2;

pub(super) use wire::WireRequest;

#[derive(Debug, thiserror::Error)]
pub enum ManagedForwardError {
    #[error(
        "managed forwarding requires the fixed placement, three distinct IPv4 loopback endpoints, and distinct per-voter SPIFFE identities"
    )]
    Placement,
    #[error("managed forwarding requires mandatory mutual TLS client authentication")]
    MutualTlsRequired,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Immutable per-voter forwarding endpoints and expected SPIFFE identities in
/// sorted voter-ID order.
#[derive(Clone, Debug)]
pub struct ManagedForwardPlacement {
    identity: ConsensusIdentity,
    addresses: [SocketAddr; 3],
    voter_principals: [String; 3],
    voter_dns_names: [String; 3],
    fingerprint: [u8; 32],
}

impl ManagedForwardPlacement {
    pub fn new(
        identity: ConsensusIdentity,
        addresses: [SocketAddr; 3],
        voter_principals: [String; 3],
        voter_dns_names: [String; 3],
    ) -> Result<Self, ManagedForwardError> {
        let mut distinct_addrs = BTreeSet::new();
        let mut distinct_principals = BTreeSet::new();
        let mut distinct_dns = BTreeSet::new();
        if identity
            .voters()
            .iter()
            .any(|voter| !is_ipv4_loopback(&voter.endpoint))
        {
            return Err(ManagedForwardError::Placement);
        }
        for i in 0..3 {
            let address = addresses[i];
            if !is_ipv4_loopback(&address)
                || address.port() == 0
                || !distinct_addrs.insert(address)
                || identity
                    .voters()
                    .iter()
                    .any(|voter| voter.endpoint == address)
            {
                return Err(ManagedForwardError::Placement);
            }
            let principal = &voter_principals[i];
            if !principal.starts_with("spiffe://")
                || principal.len() > 512
                || !distinct_principals.insert(principal.as_str())
            {
                return Err(ManagedForwardError::Placement);
            }
            let dns = &voter_dns_names[i];
            if dns.is_empty() || dns.len() > 253 || !distinct_dns.insert(dns.as_str()) {
                return Err(ManagedForwardError::Placement);
            }
        }
        let mut hash = Sha256::new();
        hash.update(MAGIC);
        hash.update(identity.fingerprint());
        for i in 0..3 {
            let SocketAddr::V4(v4) = addresses[i] else {
                return Err(ManagedForwardError::Placement);
            };
            hash.update(v4.ip().octets());
            hash.update(v4.port().to_be_bytes());
            hash.update((voter_principals[i].len() as u32).to_be_bytes());
            hash.update(voter_principals[i].as_bytes());
            hash.update((voter_dns_names[i].len() as u32).to_be_bytes());
            hash.update(voter_dns_names[i].as_bytes());
        }
        Ok(Self {
            identity,
            addresses,
            voter_principals,
            voter_dns_names,
            fingerprint: hash.finalize().into(),
        })
    }

    pub fn identity(&self) -> &ConsensusIdentity {
        &self.identity
    }

    pub fn fingerprint(&self) -> &[u8; 32] {
        &self.fingerprint
    }

    pub fn address(&self, voter_id: u64) -> Option<SocketAddr> {
        let idx = self.position(voter_id)?;
        Some(self.addresses[idx])
    }

    pub fn principal(&self, voter_id: u64) -> Option<&str> {
        let idx = self.position(voter_id)?;
        Some(self.voter_principals[idx].as_str())
    }

    pub fn dns_name(&self, voter_id: u64) -> Option<&str> {
        let idx = self.position(voter_id)?;
        Some(self.voter_dns_names[idx].as_str())
    }

    fn position(&self, voter_id: u64) -> Option<usize> {
        self.identity
            .voters()
            .iter()
            .position(|voter| voter.id == voter_id)
    }
}

/// Mutual TLS credentials for one voter's managed forwarding owner.
#[derive(Clone, Debug)]
pub struct ManagedForwardTls {
    pub server: PreparedWorkloadTls,
    pub client: PreparedForwardClientTls,
}

pub struct ManagedForwardListener(TcpListener);

impl ManagedForwardListener {
    pub async fn bind(address: SocketAddr) -> Result<Self, ManagedForwardError> {
        if !is_ipv4_loopback(&address) {
            return Err(ManagedForwardError::Placement);
        }
        Ok(Self(TcpListener::bind(address).await?))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ManagedForwardReport {
    pub joined: u64,
    pub rejected_unauthenticated: u64,
    pub rejected_mismatched_voter: u64,
    pub panics: u64,
}

#[derive(Default)]
struct Counters {
    forwards: AtomicU64,
    rejected_unauthenticated: AtomicU64,
    rejected_mismatched_voter: AtomicU64,
}

/// Cloneable control/observation handle for a live `ManagedForwardOwner`.
#[derive(Clone)]
pub struct ManagedForwardHandle {
    counters: Arc<Counters>,
    lose_next_mutation_reply: Arc<AtomicBool>,
    stop: watch::Sender<bool>,
}

impl ManagedForwardHandle {
    pub fn lose_next_mutation_reply(&self) {
        self.lose_next_mutation_reply.store(true, Ordering::Release);
    }

    pub fn forwards(&self) -> u64 {
        self.counters.forwards.load(Ordering::Acquire)
    }

    pub fn rejected_unauthenticated(&self) -> u64 {
        self.counters
            .rejected_unauthenticated
            .load(Ordering::Acquire)
    }

    pub fn rejected_mismatched_voter(&self) -> u64 {
        self.counters
            .rejected_mismatched_voter
            .load(Ordering::Acquire)
    }

    pub fn stop(&self) {
        let _ = self.stop.send(true);
    }
}

/// Owns the mTLS listener and connection tasks for one voter in a managed group.
#[must_use = "retain and finish the managed forward owner"]
pub struct ManagedForwardOwner {
    placement: ManagedForwardPlacement,
    local: u64,
    replica: PrimaryReplica,
    tls: ManagedForwardTls,
    listener: Option<TcpListener>,
    tasks: JoinSet<()>,
    slots: Arc<Semaphore>,
    counters: Arc<Counters>,
    lose_next_mutation_reply: Arc<AtomicBool>,
    stop: watch::Sender<bool>,
    report: ManagedForwardReport,
    finished: bool,
}

impl ManagedForwardOwner {
    pub fn new(
        placement: ManagedForwardPlacement,
        local: u64,
        replica: PrimaryReplica,
        listener: ManagedForwardListener,
        tls: ManagedForwardTls,
    ) -> Result<Self, ManagedForwardError> {
        if !tls.server.requires_client_certificate() {
            return Err(ManagedForwardError::MutualTlsRequired);
        }
        if replica.0.identity() != &placement.identity || replica.0.local() != local {
            return Err(ManagedForwardError::Placement);
        }
        let expected_addr = placement
            .address(local)
            .ok_or(ManagedForwardError::Placement)?;
        if listener.0.local_addr()? != expected_addr {
            return Err(ManagedForwardError::Placement);
        }
        let (stop, _) = watch::channel(false);
        Ok(Self {
            placement,
            local,
            replica,
            tls,
            listener: Some(listener.0),
            tasks: JoinSet::new(),
            slots: Arc::new(Semaphore::new(MAX_EXCHANGES)),
            counters: Arc::new(Counters::default()),
            lose_next_mutation_reply: Arc::new(AtomicBool::new(false)),
            stop,
            report: ManagedForwardReport::default(),
            finished: false,
        })
    }

    pub fn router(&self) -> PrimaryRouter {
        PrimaryRouter {
            placement: self.placement.identity.clone(),
            target: Target::ManagedForward(Box::new(ManagedForwardRouter {
                placement: self.placement.clone(),
                local: self.local,
                replica: self.replica.clone(),
                client_tls: self.tls.client.clone(),
                counters: self.counters.clone(),
            })),
        }
    }

    pub fn handle(&self) -> ManagedForwardHandle {
        ManagedForwardHandle {
            counters: self.counters.clone(),
            lose_next_mutation_reply: self.lose_next_mutation_reply.clone(),
            stop: self.stop.clone(),
        }
    }

    /// Arms a one-shot drop of the next applied mutation reply on the mTLS
    /// forwarding seam so callers observe `PrimaryError::Unknown` with no retry.
    pub fn lose_next_mutation_reply(&self) {
        self.lose_next_mutation_reply.store(true, Ordering::Release);
    }

    pub fn forwards(&self) -> u64 {
        self.counters.forwards.load(Ordering::Acquire)
    }

    pub fn rejected_unauthenticated(&self) -> u64 {
        self.counters
            .rejected_unauthenticated
            .load(Ordering::Acquire)
    }

    pub fn rejected_mismatched_voter(&self) -> u64 {
        self.counters
            .rejected_mismatched_voter
            .load(Ordering::Acquire)
    }

    pub fn stop(&self) {
        let _ = self.stop.send(true);
    }

    pub async fn run(&mut self) -> ManagedForwardReport {
        if self.finished {
            return self.report;
        }
        let mut stop_rx = self.stop.subscribe();
        while !*stop_rx.borrow() {
            let Some(listener) = self.listener.as_ref() else {
                break;
            };
            tokio::select! {
                biased;
                _ = stop_rx.changed() => break,
                Some(joined) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    self.record_join(joined);
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let Ok(permit) = self.slots.clone().try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let placement = self.placement.clone();
                    let local = self.local;
                    let replica = self.replica.clone();
                    let server_tls = self.tls.server.clone();
                    let counters = self.counters.clone();
                    let lose_reply = self.lose_next_mutation_reply.clone();
                    self.tasks.spawn(async move {
                        let _permit = permit;
                        let _ = serve_exchange(
                            stream,
                            placement,
                            local,
                            replica,
                            server_tls,
                            counters,
                            lose_reply,
                        )
                        .await;
                    });
                }
            }
        }
        self.finish().await
    }

    pub async fn finish(&mut self) -> ManagedForwardReport {
        if self.finished {
            return self.report;
        }
        let _ = self.stop.send(true);
        self.listener = None;
        while let Some(joined) = self.tasks.join_next().await {
            self.record_join(joined);
        }
        self.report.rejected_unauthenticated = self
            .counters
            .rejected_unauthenticated
            .load(Ordering::Acquire);
        self.report.rejected_mismatched_voter = self
            .counters
            .rejected_mismatched_voter
            .load(Ordering::Acquire);
        self.finished = true;
        self.report
    }

    fn record_join(&mut self, joined: Result<(), tokio::task::JoinError>) {
        match joined {
            Ok(()) => self.report.joined += 1,
            Err(_) => self.report.panics += 1,
        }
    }
}

#[derive(Clone)]
pub(super) struct ManagedForwardRouter {
    placement: ManagedForwardPlacement,
    local: u64,
    replica: PrimaryReplica,
    client_tls: PreparedForwardClientTls,
    counters: Arc<Counters>,
}

impl ManagedForwardRouter {
    pub(super) async fn route_managed(
        &self,
        request: WireRequest,
        deadline: Instant,
    ) -> Result<ManagedReply, PrimaryError> {
        if Instant::now() >= deadline {
            return Err(PrimaryError::Unavailable);
        }
        let namespace = self.placement.identity.namespace();
        let status = self.replica.driver_status();
        let mut voters: [u64; 3] = std::array::from_fn(|i| self.placement.identity.voters()[i].id);
        voters.sort_by_cached_key(|&id| {
            (
                id == self.local && status.retired,
                !(id == self.local && status.role == Role::Leader),
                id != status.leader_id,
                id != self.local,
            )
        });

        for target in voters {
            if Instant::now() >= deadline {
                break;
            }
            policy_stage(&request, target, "route");
            if target == self.local {
                let (work, actor, maintenance) = request.clone().into_owner_work(namespace)?;
                match attempt_managed_local(&self.replica, work, actor, maintenance, deadline).await
                {
                    Ok(reply) => return Ok(reply),
                    Err(AttemptError::Reroute) => continue,
                    Err(AttemptError::Terminal(error)) => return Err(error),
                }
            }
            match self.forward_remote(target, &request, deadline).await {
                Ok(reply) => return Ok(reply),
                Err(AttemptError::Reroute) => continue,
                Err(AttemptError::Terminal(error)) => return Err(error),
            }
        }
        Err(PrimaryError::Unavailable)
    }

    async fn forward_remote(
        &self,
        target: u64,
        request: &WireRequest,
        deadline: Instant,
    ) -> Result<ManagedReply, AttemptError> {
        let address = self
            .placement
            .address(target)
            .ok_or(AttemptError::Terminal(PrimaryError::PlacementMismatch))?;
        let dest_dns = self
            .placement
            .dns_name(target)
            .ok_or(AttemptError::Terminal(PrimaryError::PlacementMismatch))?;
        let dest_principal = self
            .placement
            .principal(target)
            .ok_or(AttemptError::Terminal(PrimaryError::PlacementMismatch))?;

        let frame_limit = if request.is_policy_operation() {
            wire::POLICY_REQUEST_BYTES
        } else {
            wire::REQUEST_BYTES
        };
        let encoded_request = wire::encode(request, frame_limit).map_err(|_| {
            AttemptError::Terminal(PrimaryError::Policy(PolicyAdminError::TooLarge))
        })?;

        let tcp = bounded(deadline, TcpStream::connect(address))
            .await
            .map_err(|_| AttemptError::Reroute)?;
        let _ = tcp.set_nodelay(true);
        let mut stream = self
            .client_tls
            .connect_before(tcp, dest_dns, dest_principal, deadline)
            .await
            .map_err(|_| AttemptError::Reroute)?;

        let hello = build_hello(self.placement.fingerprint(), self.local, target);
        bounded(deadline, stream.write_all(&hello))
            .await
            .map_err(|_| AttemptError::Reroute)?;
        bounded(deadline, stream.flush())
            .await
            .map_err(|_| AttemptError::Reroute)?;
        let ack = bounded(deadline, stream.read_u8())
            .await
            .map_err(|_| AttemptError::Reroute)?;
        if ack != READY {
            return Err(AttemptError::Reroute);
        }

        policy_stage(request, target, "ready");
        self.counters.forwards.fetch_add(1, Ordering::AcqRel);
        let post_send_error = if request.is_mutation() {
            PrimaryError::Unknown
        } else {
            PrimaryError::Unavailable
        };

        // Once the mutation frame write begins, any subsequent transport loss
        // MUST surface `Unknown` with zero transparent resubmit.
        policy_stage(request, target, "write_start");
        bounded(deadline, wire::send(&mut stream, &encoded_request))
            .await
            .map_err(|_| AttemptError::Terminal(post_send_error.clone()))?;
        policy_stage(request, target, "write_complete");

        let reply_limit = if request.is_policy_operation() {
            wire::POLICY_REPLY_BYTES
        } else {
            wire::REPLY_BYTES
        };
        let response: wire::WireResponse =
            bounded(deadline, wire::receive(&mut stream, reply_limit))
                .await
                .map_err(|error| {
                    let stage = match error.kind() {
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset => "closed",
                        io::ErrorKind::TimedOut => "timeout",
                        _ => "receive_failed",
                    };
                    policy_stage(request, target, stage);
                    AttemptError::Terminal(post_send_error)
                })?;
        policy_stage(request, target, "received_reply");
        response.into_result(request, self.placement.identity.namespace())
    }
}

async fn serve_exchange(
    tcp: TcpStream,
    placement: ManagedForwardPlacement,
    local: u64,
    replica: PrimaryReplica,
    server_tls: PreparedWorkloadTls,
    counters: Arc<Counters>,
    lose_next_mutation_reply: Arc<AtomicBool>,
) -> io::Result<()> {
    let _ = tcp.set_nodelay(true);
    let deadline = Instant::now() + MAX_BUDGET;
    let mut stream = match server_tls.accept_before(tcp, deadline).await {
        Ok(admitted) => admitted,
        Err(_) => {
            counters
                .rejected_unauthenticated
                .fetch_add(1, Ordering::AcqRel);
            return Ok(());
        }
    };
    let Some(peer) = stream.peer().cloned() else {
        counters
            .rejected_unauthenticated
            .fetch_add(1, Ordering::AcqRel);
        return Ok(());
    };
    if peer.ensure_live().is_err() {
        counters
            .rejected_unauthenticated
            .fetch_add(1, Ordering::AcqRel);
        return Ok(());
    }

    let mut hello = [0u8; HELLO_BYTES];
    if bounded(deadline, stream.read_exact(&mut hello))
        .await
        .is_err()
    {
        return Ok(());
    }
    let sender_id = u64::from_be_bytes(hello[40..48].try_into().expect("8 sender bytes"));
    let target_id = u64::from_be_bytes(hello[48..56].try_into().expect("8 target bytes"));
    let expected_principal = placement.principal(sender_id);
    if &hello[..8] != MAGIC
        || &hello[8..40] != placement.fingerprint()
        || target_id != local
        || sender_id == local
        || expected_principal != Some(peer.principal())
    {
        counters
            .rejected_mismatched_voter
            .fetch_add(1, Ordering::AcqRel);
        let _ = bounded(deadline, stream.write_u8(REFUSE)).await;
        let _ = bounded(deadline, stream.flush()).await;
        return Ok(());
    }
    bounded(deadline, stream.write_u8(READY)).await?;
    bounded(deadline, stream.flush()).await?;

    let request: WireRequest =
        bounded(deadline, wire::receive(&mut stream, wire::REQUEST_BYTES)).await?;
    policy_stage(&request, sender_id, "received_request");
    let policy_mutation = matches!(request, WireRequest::PolicyMutation { .. });
    if peer.ensure_live().is_err() {
        counters
            .rejected_unauthenticated
            .fetch_add(1, Ordering::AcqRel);
        return Ok(());
    }

    let is_mutation = request.is_mutation();
    let is_policy = request.is_policy_operation();
    let namespace = placement.identity.namespace();
    let (result, fallback_error) = match request.into_owner_work(namespace) {
        Ok((work, actor, maintenance)) => {
            let fallback = if is_mutation {
                PrimaryError::Unknown
            } else {
                PrimaryError::Unavailable
            };
            let result = tokio::select! {
                biased;
                _ = stream.read_u8() => {
                    if policy_mutation {
                        tracing::debug!(target: "switchyard_policy_forward", stage = "caller_interrupted", peer = sender_id);
                    }
                    return Ok(());
                },
                result = attempt_managed_local(&replica, work, actor, maintenance, deadline) => result,
            };
            (result, fallback)
        }
        Err(error) => {
            if matches!(
                error,
                PrimaryError::Policy(PolicyAdminError::Unauthenticated)
            ) {
                counters
                    .rejected_unauthenticated
                    .fetch_add(1, Ordering::AcqRel);
            }
            (
                Err(AttemptError::Terminal(error)),
                PrimaryError::InvalidRead,
            )
        }
    };

    let is_applied_mutation = matches!(
        &result,
        Ok(ManagedReply::Command(_)
            | ManagedReply::PolicyMutation(_)
            | ManagedReply::Authorized(_))
    );
    let consumed = is_applied_mutation && lose_next_mutation_reply.swap(false, Ordering::AcqRel);
    if policy_mutation {
        // A completed mutation can carry a refusal. Observe the actual result
        // and the same exchange's fault decision before dropping the stream.
        let (stage, term) = match &result {
            Ok(ManagedReply::PolicyMutation(reply)) => match &reply.outcome {
                PolicyMutationOutcome::Applied(_) => ("applied", reply.term),
                PolicyMutationOutcome::Refused(_) => ("refused", reply.term),
            },
            Err(AttemptError::Reroute) => ("reroute", 0),
            Err(AttemptError::Terminal(PrimaryError::Unavailable)) => ("unavailable", 0),
            Err(AttemptError::Terminal(PrimaryError::Unknown)) => ("unknown", 0),
            Err(AttemptError::Terminal(_)) => ("rejected", 0),
            Ok(_) => ("unexpected", 0),
        };
        tracing::debug!(target: "switchyard_policy_forward", stage, peer = sender_id, term, consumed);
    }
    if consumed {
        return Ok(());
    }

    let reply_limit = if is_policy {
        wire::POLICY_REPLY_BYTES
    } else {
        wire::REPLY_BYTES
    };
    let encoded = wire::WireResponse::from_result(result)
        .ok()
        .and_then(|response| wire::encode(&response, reply_limit).ok());
    let bytes = match encoded {
        Some(bytes) => bytes,
        None => wire::encode(&wire::WireResponse::Error(fallback_error), reply_limit)?,
    };
    bounded(deadline, wire::send(&mut stream, &bytes)).await
}

fn build_hello(fingerprint: &[u8; 32], sender: u64, target: u64) -> [u8; HELLO_BYTES] {
    let mut hello = [0u8; HELLO_BYTES];
    hello[..8].copy_from_slice(MAGIC);
    hello[8..40].copy_from_slice(fingerprint);
    hello[40..48].copy_from_slice(&sender.to_be_bytes());
    hello[48..56].copy_from_slice(&target.to_be_bytes());
    hello
}

fn is_ipv4_loopback(address: &SocketAddr) -> bool {
    matches!(address, SocketAddr::V4(v4) if v4.ip().is_loopback())
}

async fn bounded<T>(
    deadline: Instant,
    work: impl std::future::Future<Output = io::Result<T>>,
) -> io::Result<T> {
    timeout_at(deadline, work)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

/// Validates an incoming raw `SWMFWD1` hello frame (used in tests for negative
/// raw-client proofs without weakening production verification).
pub fn managed_forward_hello_bytes(
    placement: &ManagedForwardPlacement,
    sender: u64,
    target: u64,
) -> [u8; HELLO_BYTES] {
    build_hello(placement.fingerprint(), sender, target)
}
