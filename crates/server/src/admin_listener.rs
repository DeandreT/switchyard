//! Opt-in TLS/h2 entity administration. Original connection, h2 stream and RPC
//! tasks remain owned until joined; cancellation of a client does not cancel an
//! accepted broker operation. No authorization decisions are cached here.

use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

use admin_api::{
    rpc::{BackendErrorKind, EntityRpc},
    transport::TaskFamily as Tasks,
    wire,
};
use auth::{JwtPolicy, ResourceScope};
use domain::{BrokerError, NamespaceName};
use hyper::server::conn::http2;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use rustls::ServerConfig;
#[cfg(test)]
use tokio::sync::{Notify, OwnedSemaphorePermit};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::{JoinError, JoinSet},
};
use tokio_rustls::TlsAcceptor;
use tonic::{Request, Response, Status};
use tower::ServiceExt;

use crate::{AdminService, BrokerHandle, ProposeError, SubmitError};

pub mod namespace_policy;
mod subscription_rules;

// Match the broker's bounded command channel. This bounds retained RPC originals,
// from admission through actual join, across the ENTIRE listener.
const DEFAULT_MAX_IN_FLIGHT_RPCS: usize = 1_024;

/// Prepared before the durable backend is opened. The only supported ALPN is h2.
pub struct AdminTlsConfig {
    validity: Option<(u64, u64)>,
    tls: Option<Arc<ServerConfig>>,
    policy: Option<JwtPolicy>,
    #[cfg(feature = "workload-tls")]
    workload: Option<auth::workload::PreparedWorkloadTls>,
    root: ResourceScope,
    max_in_flight_rpcs: usize,
}

impl AdminTlsConfig {
    /// Preserve the time bounds of the exact identity loaded at startup.
    pub fn from_identity(
        identity: protocol_amqp::ServerIdentity,
        policy: JwtPolicy,
        root: ResourceScope,
    ) -> Result<Self, crate::StartupError> {
        let (tls, validity) = identity.into_parts();
        let mut config = Self::new(tls, policy, root)
            .map_err(|e| crate::StartupError::AdminConfiguration(e.into()))?;
        config.validity = validity;
        Ok(config)
    }

    pub fn new(
        mut tls: ServerConfig,
        policy: JwtPolicy,
        root: ResourceScope,
    ) -> Result<Self, &'static str> {
        if root.path().next().is_some() {
            return Err("native administration requires a namespace-root resource scope");
        }
        tls.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Self {
            validity: None,
            tls: Some(Arc::new(tls)),
            policy: Some(policy),
            #[cfg(feature = "workload-tls")]
            workload: None,
            root,
            max_in_flight_rpcs: DEFAULT_MAX_IN_FLIGHT_RPCS,
        })
    }

    /// Explicit certificate-only or mixed profile, prepared before storage open.
    #[cfg(feature = "workload-tls")]
    pub fn workload(
        endpoint: auth::workload::PreparedWorkloadTls,
        policy: Option<JwtPolicy>,
        root: ResourceScope,
    ) -> Result<Self, &'static str> {
        if root.path().next().is_some() || endpoint.namespace() != &root {
            return Err("native administration requires the endpoint namespace root");
        }
        if !endpoint.requires_client_certificate() && policy.is_none() {
            return Err("optional client certificates require alternative JWT credentials");
        }
        Ok(Self {
            validity: endpoint.listener_validity(),
            tls: None,
            policy,
            workload: Some(endpoint),
            root,
            max_in_flight_rpcs: DEFAULT_MAX_IN_FLIGHT_RPCS,
        })
    }

    /// Bounds accepted RPCs across all connections, not per HTTP/2 peer. This
    /// prepared configuration owns no live tasks; invalid limits fail safely.
    pub fn with_max_in_flight_rpcs(mut self, limit: usize) -> Result<Self, &'static str> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&limit) {
            return Err("native administration RPC limit is outside the supported range");
        }
        self.max_in_flight_rpcs = limit;
        Ok(self)
    }
}

struct Admission {
    retired: bool,
    permits: Arc<Semaphore>,
    // A completed JoinHandle is still retained until explicitly joined.
    calls: Tasks,
    #[cfg(test)]
    admitted: Arc<Notify>,
    // Persistent across task completion/reaping: an empty family is not proof
    // that no RPC original was spawned.
    #[cfg(test)]
    admitted_count: std::sync::atomic::AtomicUsize,
}

#[cfg(all(test, feature = "workload-tls"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AdmissionAttemptId(usize);

#[cfg(all(test, feature = "workload-tls"))]
#[derive(Clone, Copy, Debug)]
struct AdmissionDecision {
    attempt: AdmissionAttemptId,
    retired: bool,
    admitted_count: usize,
}

#[cfg(all(test, feature = "workload-tls"))]
struct AdmissionTrace {
    next_id: std::sync::atomic::AtomicUsize,
    entered: watch::Sender<Option<AdmissionAttemptId>>,
    decided: watch::Sender<Option<AdmissionDecision>>,
}

#[cfg(all(test, feature = "workload-tls"))]
impl AdmissionTrace {
    fn new() -> Self {
        Self {
            next_id: std::sync::atomic::AtomicUsize::new(0),
            entered: watch::channel(None).0,
            decided: watch::channel(None).0,
        }
    }

    fn enter(&self) -> AdmissionAttemptId {
        let attempt = AdmissionAttemptId(
            self.next_id
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1,
        );
        self.entered.send_replace(Some(attempt));
        attempt
    }
}

// Declared AFTER acquiring the real admission guard, so this acknowledgement
// runs on every critical-section exit (including refusal), BEFORE unlocking it.
// It observes the existing decision; it implements no alternative admission.
#[cfg(all(test, feature = "workload-tls"))]
struct AdmissionDecisionAck<'a> {
    trace: &'a AdmissionTrace,
    attempt: AdmissionAttemptId,
    admission: &'a Admission,
}

#[cfg(all(test, feature = "workload-tls"))]
impl Drop for AdmissionDecisionAck<'_> {
    fn drop(&mut self) {
        self.trace.decided.send_replace(Some(AdmissionDecision {
            attempt: self.attempt,
            retired: self.admission.retired,
            admitted_count: self
                .admission
                .admitted_count
                .load(std::sync::atomic::Ordering::SeqCst),
        }));
    }
}

#[derive(Clone)]
pub struct AdminRetirement {
    admission: Arc<Mutex<Admission>>,
    signal: watch::Sender<bool>,
    rule_calls: Arc<Semaphore>,
    #[cfg(all(test, feature = "workload-tls"))]
    admission_trace: Arc<AdmissionTrace>,
}

impl AdminRetirement {
    /// Linearizes retirement against RPC acceptance, including existing h2 peers.
    pub fn request(&self) {
        self.admission.lock().expect("admin admission lock").retired = true;
        self.signal.send_replace(true);
    }

    async fn requested(&self) {
        requested(self.signal.subscribe()).await;
    }
}

async fn requested(mut signal: watch::Receiver<bool>) {
    if *signal.borrow_and_update() {
        return;
    }
    let _ = signal.changed().await;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReapKind {
    Rpc,
    Stream,
    Connection,
}

impl ReapKind {
    fn next(self) -> Self {
        match self {
            Self::Rpc => Self::Stream,
            Self::Stream => Self::Connection,
            Self::Connection => Self::Rpc,
        }
    }

    fn failure(self) -> &'static str {
        match self {
            Self::Rpc => "admin RPC task failed",
            Self::Stream => "admin stream task failed",
            Self::Connection => "admin connection task failed",
        }
    }
}

/// Rotating priority gives every continuously ready family a turn within three
/// joins. An always-ready stream family cannot starve completed RPC originals.
async fn reap_tasks(
    turn: ReapKind,
    calls: &Tasks,
    streams: &Tasks,
    connections: &mut JoinSet<()>,
) -> (ReapKind, Result<(), JoinError>) {
    let call = calls.next_live();
    let stream = streams.next_live();
    let connection = async {
        match connections.join_next().await {
            Some(joined) => joined,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(call, stream, connection);
    let mut futures: [Pin<&mut (dyn Future<Output = Result<(), JoinError>> + Send)>; 3] =
        [call.as_mut(), stream.as_mut(), connection.as_mut()];
    std::future::poll_fn(|cx| {
        for offset in 0..3 {
            let index = (turn as usize + offset) % 3;
            if let Poll::Ready(result) = futures[index].as_mut().poll(cx) {
                return Poll::Ready((
                    [ReapKind::Rpc, ReapKind::Stream, ReapKind::Connection][index],
                    result,
                ));
            }
        }
        Poll::Pending
    })
    .await
}

type Rpc = EntityRpc<BrokerHandle, fn(&SubmitError) -> BackendErrorKind>;

#[derive(Clone)]
struct OwnedRpc {
    rpc: Arc<Rpc>,
    retirement: AdminRetirement,
    #[cfg(feature = "workload-tls")]
    connection: Option<admin_api::workload::Connection>,
}

#[cfg(all(
    feature = "local-partition-test-support",
    target_os = "linux",
    debug_assertions
))]
struct NativeCreateWaiter<T>(Option<tokio::sync::oneshot::Receiver<T>>);

#[cfg(all(
    feature = "local-partition-test-support",
    target_os = "linux",
    debug_assertions
))]
impl<T> NativeCreateWaiter<T> {
    async fn wait(mut self) -> Result<T, tokio::sync::oneshot::error::RecvError> {
        let result = self.0.as_mut().expect("original native waiter").await;
        self.0 = None;
        result
    }
}

#[cfg(all(
    feature = "local-partition-test-support",
    target_os = "linux",
    debug_assertions
))]
impl<T> Drop for NativeCreateWaiter<T> {
    fn drop(&mut self) {
        if let Some(receiver) = self.0.take() {
            drop(receiver);
            tracing::debug!(target: "switchyard_native_boundary", event = "waiter_dropped");
        }
    }
}

fn parse_grpc_timeout(metadata: &tonic::metadata::MetadataMap) -> Result<Option<Duration>, Status> {
    let mut values = metadata.get_all("grpc-timeout").iter();
    let Some(raw) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Status::invalid_argument("invalid grpc-timeout header"));
    }
    let text = raw
        .to_str()
        .map_err(|_| Status::invalid_argument("invalid grpc-timeout header"))?;
    if text.len() < 2 || text.len() > 9 {
        return Err(Status::invalid_argument("invalid grpc-timeout header"));
    }
    let (digits, unit) = text.split_at(text.len() - 1);
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Status::invalid_argument("invalid grpc-timeout header"));
    }
    let value: u64 = digits
        .parse()
        .map_err(|_| Status::invalid_argument("invalid grpc-timeout header"))?;
    let duration = match unit {
        "H" => Duration::from_secs(value.saturating_mul(3_600)),
        "M" => Duration::from_secs(value.saturating_mul(60)),
        "S" => Duration::from_secs(value),
        "m" => Duration::from_millis(value),
        "u" => Duration::from_micros(value),
        "n" => Duration::from_nanos(value),
        _ => return Err(Status::invalid_argument("invalid grpc-timeout header")),
    };
    Ok(Some(duration))
}

/// Upper bound on any client-supplied `grpc-timeout` deadline accepted at
/// native administration ingress so untrusted headers cannot create multi-year
/// deadlines or stall broker/shutdown custody.
const MAX_CLIENT_GRPC_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) fn request_control_from_metadata(
    metadata: &tonic::metadata::MetadataMap,
) -> Result<crate::RequestControl, Status> {
    let now = tokio::time::Instant::now();
    let deadline = match parse_grpc_timeout(metadata)? {
        Some(Duration::ZERO) => return Err(Status::deadline_exceeded("request deadline expired")),
        Some(timeout) => Some(now + timeout.min(MAX_CLIENT_GRPC_TIMEOUT)),
        None => None,
    };
    Ok(crate::RequestControl::from_origin(now, deadline))
}

impl OwnedRpc {
    async fn call_with_control<T: Send + 'static>(
        &self,
        control: crate::RequestControl,
        work: impl Future<Output = Result<T, Status>> + Send + 'static,
    ) -> Result<T, Status> {
        self.call_inner(
            control,
            work,
            #[cfg(all(
                feature = "local-partition-test-support",
                target_os = "linux",
                debug_assertions
            ))]
            false,
        )
        .await
    }

    async fn call_inner<T: Send + 'static>(
        &self,
        control: crate::RequestControl,
        work: impl Future<Output = Result<T, Status>> + Send + 'static,
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        observe_waiter: bool,
    ) -> Result<T, Status> {
        #[cfg(all(test, feature = "workload-tls"))]
        let attempt = self.retirement.admission_trace.enter();
        let (send, receive) = tokio::sync::oneshot::channel();
        {
            let admission = self
                .retirement
                .admission
                .lock()
                .expect("admin admission lock");
            #[cfg(all(test, feature = "workload-tls"))]
            let _decision_ack = AdmissionDecisionAck {
                trace: &self.retirement.admission_trace,
                attempt,
                admission: &admission,
            };
            if admission.retired {
                return Err(Status::unavailable("administration is retiring"));
            }
            #[cfg(feature = "workload-tls")]
            if self
                .connection
                .as_ref()
                .is_some_and(|connection| connection.ensure_live().is_err())
            {
                return Err(Status::unauthenticated("connection authorization expired"));
            }
            if control.is_expired() {
                return Err(Status::deadline_exceeded("request deadline expired"));
            }
            // No waiting task is spawned for an excess request. The same lock
            // linearizes the retiring gate, global capacity and original spawn.
            let permit = admission.permits.clone().try_acquire_owned().map_err(|_| {
                Status::resource_exhausted("native administration RPC capacity reached")
            })?;
            admission.calls.spawn_retained(
                async move {
                    // This original task survives stream cancellation and retains
                    // the backend response until it can answer or observe disconnect.
                    let result = crate::with_request_control(control, work).await;
                    #[cfg(all(
                        feature = "local-partition-test-support",
                        target_os = "linux",
                        debug_assertions
                    ))]
                    if observe_waiter {
                        let backend_ok = result.is_ok();
                        let delivered = send.send(result).is_ok();
                        tracing::debug!(target: "switchyard_native_boundary",
                            event = "retained_create_completed", backend_ok, delivered);
                        return;
                    }
                    let _ = send.send(result);
                },
                Some(permit),
            );
            #[cfg(test)]
            {
                admission
                    .admitted_count
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                admission.admitted.notify_one();
            }
        }
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        if observe_waiter {
            return NativeCreateWaiter(Some(receive))
                .wait()
                .await
                .map_err(|_| Status::internal("entity operation failed"))?;
        }
        receive
            .await
            .map_err(|_| Status::internal("entity operation failed"))?
    }
}

#[tonic::async_trait]
impl wire::entity_service_server::EntityService for OwnedRpc {
    async fn create_entity(
        &self,
        request: Request<wire::CreateEntityRequest>,
    ) -> Result<Response<wire::Entity>, Status> {
        let control = request_control_from_metadata(request.metadata())?;
        let rpc = self.rpc.clone();
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        if std::env::var_os("SWITCHYARD_TEST_PARTITION_PIPE").as_deref() == Some("1".as_ref())
            && request.get_ref().namespace == "tenant"
            && matches!(
                request.get_ref().path.as_str(),
                "native-lost-reply" | "native-cancelled-create"
            )
        {
            tracing::debug!(target: "switchyard_native_boundary", event = "native_create",
                fixture = %request.get_ref().path);
            return self
                .call_inner(
                    control,
                    async move { rpc.create_entity(request).await },
                    true,
                )
                .await;
        }
        self.call_with_control(control, async move { rpc.create_entity(request).await })
            .await
    }
    async fn get_entity(
        &self,
        request: Request<wire::GetEntityRequest>,
    ) -> Result<Response<wire::Entity>, Status> {
        let control = request_control_from_metadata(request.metadata())?;
        let rpc = self.rpc.clone();
        self.call_with_control(control, async move { rpc.get_entity(request).await })
            .await
    }
    async fn list_entities(
        &self,
        request: Request<wire::ListEntitiesRequest>,
    ) -> Result<Response<wire::ListEntitiesResponse>, Status> {
        let control = request_control_from_metadata(request.metadata())?;
        let rpc = self.rpc.clone();
        self.call_with_control(control, async move { rpc.list_entities(request).await })
            .await
    }
    async fn update_entity(
        &self,
        request: Request<wire::UpdateEntityRequest>,
    ) -> Result<Response<wire::Operation>, Status> {
        let control = request_control_from_metadata(request.metadata())?;
        let rpc = self.rpc.clone();
        self.call_with_control(control, async move { rpc.update_entity(request).await })
            .await
    }
    async fn delete_entity(
        &self,
        request: Request<wire::DeleteEntityRequest>,
    ) -> Result<Response<wire::Operation>, Status> {
        let control = request_control_from_metadata(request.metadata())?;
        let rpc = self.rpc.clone();
        self.call_with_control(control, async move { rpc.delete_entity(request).await })
            .await
    }
    async fn get_entity_generation(
        &self,
        request: Request<wire::GetEntityGenerationRequest>,
    ) -> Result<Response<wire::EntityGeneration>, Status> {
        let control = request_control_from_metadata(request.metadata())?;
        let rpc = self.rpc.clone();
        self.call_with_control(
            control,
            async move { rpc.get_entity_generation(request).await },
        )
        .await
    }
}

pub fn classify(error: &SubmitError) -> BackendErrorKind {
    use cluster::consensus::driver::primary::PrimaryError;

    match error {
        SubmitError::BrokerStopped => {
            tracing::debug!("native administration broker stopped");
            BackendErrorKind::Unavailable
        }
        SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable)) => {
            tracing::debug!("native administration quorum request unavailable");
            BackendErrorKind::Unavailable
        }
        SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unknown) | ProposeError::LocalTopicOutcomeUnknown,
        ) => BackendErrorKind::MutationOutcomeUnknown,
        SubmitError::Propose(
            ProposeError::ClockWentBackward { .. }
            | ProposeError::Primary(PrimaryError::ClockRegression { .. }),
        ) => BackendErrorKind::FailedPrecondition,
        SubmitError::Propose(ProposeError::Primary(
            PrimaryError::WrongNamespace
            | PrimaryError::InvalidCommand(_)
            | PrimaryError::UnstagedReceiveDelete
            | PrimaryError::InvalidRead,
        )) => BackendErrorKind::InvalidArgument,
        SubmitError::Propose(
            ProposeError::Broker(error) | ProposeError::Primary(PrimaryError::Read(error)),
        ) => match error {
            BrokerError::QueueAlreadyExists
            | BrokerError::TopicAlreadyExists
            | BrokerError::SubscriptionAlreadyExists
            | BrokerError::EntityAlreadyExists => BackendErrorKind::AlreadyExists,
            BrokerError::EntityNotFound
            | BrokerError::QueueNotFound
            | BrokerError::TopicNotFound
            | BrokerError::SubscriptionNotFound => BackendErrorKind::NotFound,
            BrokerError::QueueConfig(_)
            | BrokerError::TopicConfig(_)
            | BrokerError::SubscriptionConfig(_)
            | BrokerError::RuleConfig(_)
            | BrokerError::EntityPathReserved
            | BrokerError::DeadLetterQueueIsReserved => BackendErrorKind::InvalidArgument,
            BrokerError::SubscriptionLimitExceeded { .. }
            | BrokerError::RuleLimitExceeded { .. }
            | BrokerError::SqlRuleLimitExceeded { .. }
            | BrokerError::RetainedCapacityExceeded { .. }
            | BrokerError::NamespaceRateExceeded { .. }
            | BrokerError::NamespaceBacklogFull { .. }
            | BrokerError::StaleEntityBinding => BackendErrorKind::FailedPrecondition,
            _ => BackendErrorKind::Internal,
        },
        _ => BackendErrorKind::Internal,
    }
}

pub struct AdminListenerService {
    listener: Option<TcpListener>,
    config: AdminTlsConfig,
    backend: AdminService,
    retirement: AdminRetirement,
    // Separate from admission: even a local transport failure cannot begin
    // protocol cleanup before the coordinator retires BOTH admissions.
    cleanup: watch::Sender<bool>,
    connections: JoinSet<()>,
    streams: Tasks,
    calls: Tasks,
    reap_turn: ReapKind,
    admission_timeout: Duration,
    failure: Option<io::Error>,
    finished: bool,
}

impl AdminListenerService {
    pub fn new(
        listener: TcpListener,
        config: AdminTlsConfig,
        broker: BrokerHandle,
        namespace: NamespaceName,
        admission_timeout: Duration,
    ) -> Self {
        let lifecycle_enabled = broker.native_lifecycle_namespace().is_some();
        let mut backend = AdminService::new(namespace, broker);
        if lifecycle_enabled {
            let mut epoch = [0; admin_api::LIFECYCLE_EPOCH_BYTES];
            if rustls::crypto::ring::default_provider()
                .secure_random
                .fill(&mut epoch)
                .is_ok()
            {
                backend = backend.with_lifecycle_epoch(epoch);
            } else {
                tracing::error!("native lifecycle disabled: could not create a listener epoch");
            }
        }
        let (signal, _) = watch::channel(false);
        let (cleanup, _) = watch::channel(false);
        let retirement = AdminRetirement {
            admission: Arc::new(Mutex::new(Admission {
                retired: false,
                permits: Arc::new(Semaphore::new(config.max_in_flight_rpcs)),
                calls: Tasks::default(),
                #[cfg(test)]
                admitted: Arc::default(),
                #[cfg(test)]
                admitted_count: std::sync::atomic::AtomicUsize::new(0),
            })),
            signal,
            rule_calls: Arc::new(Semaphore::new(subscription_rules::MAX_IN_FLIGHT)),
            #[cfg(all(test, feature = "workload-tls"))]
            admission_trace: Arc::new(AdmissionTrace::new()),
        };
        let calls = retirement
            .admission
            .lock()
            .expect("admin admission lock")
            .calls
            .clone();
        Self {
            listener: Some(listener),
            config,
            backend,
            retirement,
            cleanup,
            connections: JoinSet::new(),
            streams: Tasks::default(),
            calls,
            reap_turn: ReapKind::Rpc,
            admission_timeout,
            failure: None,
            finished: false,
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener
            .as_ref()
            .ok_or_else(|| io::Error::other("admin listener retired"))?
            .local_addr()
    }

    pub fn retirement_handle(&self) -> AdminRetirement {
        self.retirement.clone()
    }

    pub(crate) fn trust_input(&self) -> (watch::Receiver<bool>, Option<(u64, u64)>) {
        (self.retirement.signal.subscribe(), self.config.validity)
    }

    /// Cancellation-safe accept pump: all admitted sockets belong to `self`.
    pub async fn serve(&mut self) {
        let Some(listener) = self.listener.as_ref() else {
            return;
        };
        loop {
            tokio::select! {
                biased;
                () = self.retirement.requested() => break,
                // Reap before accepts, fairly across all original families.
                (kind, joined) = reap_tasks(self.reap_turn, &self.calls, &self.streams, &mut self.connections) => {
                    self.reap_turn = kind.next();
                    if joined.is_err() { self.failure = Some(io::Error::other(kind.failure())); self.retirement.request(); break; }
                },
                accepted = listener.accept() => {
                    let (socket, _) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => { self.failure = Some(error); self.retirement.request(); break; }
                    };
                    let tls_config = self.config.tls.clone();
                    let policy = self.config.policy.clone();
                    let root = self.config.root.clone();
                    let backend = self.backend.clone();
                    let retirement = self.retirement.clone();
                    #[cfg(feature = "workload-tls")]
                    let workload = self.config.workload.clone();
                    let cleanup = self.cleanup.subscribe();
                    let streams = self.streams.clone();
                    let accepted_at = tokio::time::Instant::now();
                    let deadline = accepted_at.checked_add(self.admission_timeout).unwrap_or_else(|| accepted_at + Duration::from_secs(60 * 60 * 24 * 365));
                    self.connections.spawn(async move {
                        #[cfg(feature = "workload-tls")]
                        if let Some(endpoint) = workload {
                            let tls = tokio::select! {
                                biased;
                                () = requested(cleanup.clone()) => return,
                                result = endpoint.accept_before(socket, deadline) => match result { Ok(tls) => tls, Err(_) => return },
                            };
                            if tls.alpn_protocol() != Some(b"h2") { return; }
                            let Ok(connection) = admin_api::workload::Connection::from_admitted(endpoint, &tls) else { return; };
                            let rpc = EntityRpc::with_workload_connection(backend, policy, root, classify as fn(&SubmitError) -> BackendErrorKind, connection.clone()).expect("prepared namespace root");
                            let service = OwnedRpc { rpc: Arc::new(rpc), retirement, connection: Some(connection) };
                            serve_h2(tls, service, streams, cleanup).await;
                            return;
                        }
                        let acceptor = TlsAcceptor::from(tls_config.expect("prepared legacy TLS"));
                        let tls = tokio::select! {
                            biased;
                            () = requested(cleanup.clone()) => return,
                            result = tokio::time::timeout_at(deadline, acceptor.accept(socket)) => match result {
                                Ok(Ok(tls)) => tls,
                                _ => return,
                            },
                        };
                        if tls.get_ref().1.alpn_protocol() != Some(b"h2") { return; }
                        let rpc = EntityRpc::new(backend, policy.expect("prepared legacy JWT"), root, classify as fn(&SubmitError) -> BackendErrorKind).expect("prepared namespace root");
                        let service = OwnedRpc { rpc: Arc::new(rpc), retirement, #[cfg(feature = "workload-tls")] connection: None };
                        serve_h2(tls, service, streams, cleanup).await;
                    });
                },
            }
        }
        // Close TCP admission before either transport's cleanup stage starts.
        self.listener.take();
    }

    pub async fn finish(&mut self) {
        self.retirement.request();
        self.serve().await;
        self.cleanup.send_replace(true);
        while let Some(joined) = self.connections.join_next().await {
            if joined.is_err() {
                self.failure
                    .get_or_insert_with(|| io::Error::other("admin connection task failed"));
            }
        }
        // Connections can spawn streams, streams can spawn calls. Join in that
        // order, never abort or substitute a cancellation receipt for completion.
        while let Some(stream) = self.streams.join_next().await {
            if stream.is_err() {
                self.failure
                    .get_or_insert_with(|| io::Error::other("admin stream task failed"));
            }
        }
        while let Some(call) = self.calls.join_next().await {
            if call.is_err() {
                self.failure
                    .get_or_insert_with(|| io::Error::other("admin RPC task failed"));
            }
        }
        self.finished = true;
    }

    /// Extracts a terminal failure only after every original task was joined.
    pub fn take_failure(&mut self) -> Option<io::Error> {
        assert!(
            self.finished && self.listener.is_none() && self.connections.is_empty(),
            "admin listener drains before extraction"
        );
        assert!(
            self.streams.is_empty() && self.calls.is_empty(),
            "admin stream and RPC originals drain before extraction"
        );
        self.failure.take()
    }
}

async fn serve_h2<Io>(tls: Io, service: OwnedRpc, streams: Tasks, cleanup: watch::Receiver<bool>)
where
    Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    #[cfg(feature = "workload-tls")]
    let context = service.connection.clone();
    let expiry = async {
        #[cfg(feature = "workload-tls")]
        if let Some(context) = context {
            return context.expired().await;
        }
        std::future::pending::<()>().await;
    };
    tokio::pin!(expiry);
    let rules = subscription_rules::service(service.clone());
    let service = tonic::service::Routes::new(
        wire::entity_service_server::EntityServiceServer::new(service),
    )
    .add_service(rules)
    .prepare()
    .map_request(|request: hyper::Request<hyper::body::Incoming>| {
        request.map(tonic::body::Body::new)
    });
    let mut builder = http2::Builder::new(streams);
    builder.timer(TokioTimer::new());
    let connection = builder.serve_connection(TokioIo::new(tls), TowerToHyperService::new(service));
    tokio::pin!(connection);
    tokio::select! {
        biased;
        // Dropping this socket driver does not drop retained RPC originals or
        // refund their listener-global permits. Stream originals are also joined.
        () = &mut expiry => {},
        () = requested(cleanup) => {
            connection.as_mut().graceful_shutdown();
            tokio::select! { biased; () = &mut expiry => {}, _ = connection => {} }
        },
        _ = &mut connection => {},
    }
}

#[cfg(test)]
#[path = "admin_listener_tests.rs"]
mod tests;

#[cfg(test)]
mod deadline_tests {
    use tonic::{Code, metadata::MetadataMap};

    use super::*;

    #[test]
    fn grpc_timeout_parser_accepts_valid_units_and_rejects_malformed_values() {
        let parse = |value: &str| {
            let mut map = MetadataMap::new();
            map.insert("grpc-timeout", value.parse().unwrap());
            parse_grpc_timeout(&map)
        };
        assert_eq!(parse_grpc_timeout(&MetadataMap::new()).unwrap(), None);
        assert_eq!(parse("2H").unwrap(), Some(Duration::from_secs(7_200)));
        assert_eq!(parse("3M").unwrap(), Some(Duration::from_secs(180)));
        assert_eq!(parse("4S").unwrap(), Some(Duration::from_secs(4)));
        assert_eq!(parse("250m").unwrap(), Some(Duration::from_millis(250)));
        assert_eq!(parse("500u").unwrap(), Some(Duration::from_micros(500)));
        assert_eq!(parse("750n").unwrap(), Some(Duration::from_nanos(750)));
        assert_eq!(parse("0m").unwrap(), Some(Duration::ZERO));

        for invalid in ["S", "123456789S", "-5S", "10x", "abc"] {
            let status = parse(invalid).unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument, "{invalid:?}");
        }
        let mut duplicate = MetadataMap::new();
        duplicate.append("grpc-timeout", "1S".parse().unwrap());
        duplicate.append("grpc-timeout", "2S".parse().unwrap());
        assert_eq!(
            parse_grpc_timeout(&duplicate).unwrap_err().code(),
            Code::InvalidArgument
        );
    }

    #[tokio::test(start_paused = true)]
    async fn zero_grpc_timeout_refuses_pre_admission_and_positive_sets_deadline() {
        let mut zero = MetadataMap::new();
        zero.insert("grpc-timeout", "0m".parse().unwrap());
        assert_eq!(
            request_control_from_metadata(&zero).unwrap_err().code(),
            Code::DeadlineExceeded
        );

        let now = tokio::time::Instant::now();
        let mut bounded = MetadataMap::new();
        bounded.insert("grpc-timeout", "400m".parse().unwrap());
        let control = request_control_from_metadata(&bounded).unwrap();
        assert_eq!(control.originated_at(), now);
        assert_eq!(control.deadline(), Some(now + Duration::from_millis(400)));

        let unbounded = request_control_from_metadata(&MetadataMap::new()).unwrap();
        assert_eq!(unbounded.originated_at(), now);
        assert_eq!(unbounded.deadline(), None);

        let mut huge = MetadataMap::new();
        huge.insert("grpc-timeout", "99999999H".parse().unwrap());
        let clamped = request_control_from_metadata(&huge).unwrap();
        assert_eq!(clamped.originated_at(), now);
        assert_eq!(clamped.deadline(), Some(now + MAX_CLIENT_GRPC_TIMEOUT));
    }
}
