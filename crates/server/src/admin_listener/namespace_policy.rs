//! Opt-in TLS/HTTP/2 listener exposing `NamespacePolicyService` alongside the
//! owner-gated `EntityService` (`GetEntity`) for managed namespace policy mode.
//!
//! Authenticates Bearer JWT credentials and parses `grpc-timeout` BEFORE
//! polling or decoding the protobuf body, bounds request wire bytes to 64 KiB
//! (`MAX_REQUEST_BYTES`), and retains admitted RPC originals through explicit
//! join on retirement.

use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use admin_api::{
    policy_admin::PolicyBackend,
    rpc::{ManagedEntityRpc, NamespacePolicyRpc},
    transport::TaskFamily as Tasks,
    wire::{
        entity_service_server::EntityServiceServer,
        namespace_policy_service_server::NamespacePolicyServiceServer,
    },
};
use auth::policy_admin::{MAX_REPLY_BYTES, MAX_REQUEST_BYTES, VerifyProfile};
use domain::NamespaceName;
use hyper::{
    Request, Response,
    body::{Body as HttpBody, Bytes, Frame},
    server::conn::http2,
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use rustls::ServerConfig;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, Sleep, sleep_until},
};
use tokio_rustls::TlsAcceptor;
use tonic::{Status, body::Body, metadata::MetadataMap, server::NamedService};
use tower::{Service, ServiceExt};

use super::{
    DEFAULT_MAX_IN_FLIGHT_RPCS, ReapKind, reap_tasks, request_control_from_metadata, requested,
};

const BODY_DEADLINE: Duration = Duration::from_secs(10);
// 5-byte gRPC frame prefix + 64 KiB bounded protobuf payload.
const MAX_GRPC_FRAME_BYTES: usize = MAX_REQUEST_BYTES + 5;

/// Prepared TLS + immutable offline JWT verification profile for managed
/// native policy administration. Only ALPN `h2` is negotiated.
pub struct ManagedAdminTlsConfig {
    tls: Arc<ServerConfig>,
    verify_profile: VerifyProfile,
    max_in_flight_rpcs: usize,
}

impl ManagedAdminTlsConfig {
    pub fn new(
        mut tls: ServerConfig,
        verify_profile: VerifyProfile,
        namespace: &NamespaceName,
    ) -> Result<Self, &'static str> {
        let root = verify_profile.namespace_root();
        if root.path().next().is_some() || root.host().split('.').next() != Some(namespace.as_str())
        {
            return Err("managed native administration requires a matching namespace root");
        }
        tls.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Self {
            tls: Arc::new(tls),
            verify_profile,
            max_in_flight_rpcs: DEFAULT_MAX_IN_FLIGHT_RPCS,
        })
    }

    pub fn with_max_in_flight_rpcs(mut self, limit: usize) -> Result<Self, &'static str> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&limit) {
            return Err("managed native administration RPC limit is outside the supported range");
        }
        self.max_in_flight_rpcs = limit;
        Ok(self)
    }
}

struct ManagedAdmission {
    retired: bool,
    permits: Arc<Semaphore>,
    calls: Tasks,
}

#[derive(Clone)]
pub struct ManagedAdminRetirement {
    admission: Arc<Mutex<ManagedAdmission>>,
    signal: watch::Sender<bool>,
}

impl ManagedAdminRetirement {
    /// Linearizes retirement against RPC acceptance, including live HTTP/2 peers.
    pub fn request(&self) {
        self.admission
            .lock()
            .expect("managed admin admission lock")
            .retired = true;
        self.signal.send_replace(true);
    }

    async fn requested(&self) {
        requested(self.signal.subscribe()).await;
    }
}

impl ManagedAdminRetirement {
    async fn admit_and_run<T: Send + 'static>(
        &self,
        control: crate::RequestControl,
        work: impl Future<Output = Result<T, Status>> + Send + 'static,
    ) -> Result<T, Status> {
        let (send, receive) = tokio::sync::oneshot::channel();
        {
            let admission = self.admission.lock().expect("managed admin admission lock");
            if admission.retired {
                return Err(Status::unavailable("administration is retiring"));
            }
            if control.is_expired() {
                return Err(Status::deadline_exceeded("request deadline expired"));
            }
            let permit = admission.permits.clone().try_acquire_owned().map_err(|_| {
                Status::resource_exhausted("managed native administration RPC capacity reached")
            })?;
            admission.calls.spawn_retained(
                async move {
                    let result = crate::with_request_control(control, work).await;
                    let _ = send.send(result);
                },
                Some(permit),
            );
        }
        receive
            .await
            .map_err(|_| Status::internal("namespace policy operation failed"))?
    }
}

/// Opt-in TLS/HTTP/2 listener exposing `NamespacePolicyService` and owner-gated
/// `EntityService::GetEntity` against one quorum-backed [`PolicyBackend`].
pub struct ManagedAdminListenerService<P: PolicyBackend> {
    listener: Option<TcpListener>,
    config: ManagedAdminTlsConfig,
    policy_rpc: Arc<NamespacePolicyRpc<P>>,
    entity_rpc: Arc<ManagedEntityRpc<P>>,
    retirement: ManagedAdminRetirement,
    cleanup: watch::Sender<bool>,
    connections: JoinSet<()>,
    streams: Tasks,
    calls: Tasks,
    reap_turn: ReapKind,
    admission_timeout: Duration,
    failure: Option<io::Error>,
    finished: bool,
}

impl<P: PolicyBackend> ManagedAdminListenerService<P> {
    pub fn new(
        listener: TcpListener,
        config: ManagedAdminTlsConfig,
        backend: P,
        namespace: NamespaceName,
        admission_timeout: Duration,
    ) -> Result<Self, &'static str> {
        let policy_rpc = NamespacePolicyRpc::new(namespace, config.verify_profile.clone(), backend)
            .map_err(|_| "managed native administration requires a matching namespace root")?;
        let entity_rpc = policy_rpc.entity_rpc();
        let (signal, _) = watch::channel(false);
        let (cleanup, _) = watch::channel(false);
        let calls = Tasks::default();
        let retirement = ManagedAdminRetirement {
            admission: Arc::new(Mutex::new(ManagedAdmission {
                retired: false,
                permits: Arc::new(Semaphore::new(config.max_in_flight_rpcs)),
                calls: calls.clone(),
            })),
            signal,
        };
        Ok(Self {
            listener: Some(listener),
            config,
            policy_rpc: Arc::new(policy_rpc),
            entity_rpc: Arc::new(entity_rpc),
            retirement,
            cleanup,
            connections: JoinSet::new(),
            streams: Tasks::default(),
            calls,
            reap_turn: ReapKind::Rpc,
            admission_timeout,
            failure: None,
            finished: false,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener
            .as_ref()
            .ok_or_else(|| io::Error::other("managed admin listener retired"))?
            .local_addr()
    }

    pub fn retirement_handle(&self) -> ManagedAdminRetirement {
        self.retirement.clone()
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
                (kind, joined) = reap_tasks(
                    self.reap_turn,
                    &self.calls,
                    &self.streams,
                    &mut self.connections,
                ) => {
                    self.reap_turn = kind.next();
                    if joined.is_err() {
                        self.failure = Some(io::Error::other(kind.failure()));
                        self.retirement.request();
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let (socket, _) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            self.failure = Some(error);
                            self.retirement.request();
                            break;
                        }
                    };
                    let tls_config = Arc::clone(&self.config.tls);
                    let policy_rpc = Arc::clone(&self.policy_rpc);
                    let entity_rpc = Arc::clone(&self.entity_rpc);
                    let retirement = self.retirement.clone();
                    let cleanup = self.cleanup.subscribe();
                    let streams = self.streams.clone();
                    let accepted_at = Instant::now();
                    let deadline = accepted_at
                        .checked_add(self.admission_timeout)
                        .unwrap_or_else(|| accepted_at + Duration::from_secs(60 * 60 * 24 * 365));
                    self.connections.spawn(async move {
                        let acceptor = TlsAcceptor::from(tls_config);
                        let tls = tokio::select! {
                            biased;
                            () = requested(cleanup.clone()) => return,
                            result = tokio::time::timeout_at(deadline, acceptor.accept(socket)) => {
                                match result {
                                    Ok(Ok(tls)) => tls,
                                    _ => return,
                                }
                            }
                        };
                        if tls.get_ref().1.alpn_protocol() != Some(b"h2") {
                            return;
                        }
                        serve_managed_h2(tls, policy_rpc, entity_rpc, retirement, streams, cleanup)
                            .await;
                    });
                }
            }
        }
        self.listener.take();
    }

    pub async fn finish(&mut self) {
        self.retirement.request();
        self.serve().await;
        self.cleanup.send_replace(true);
        while let Some(joined) = self.connections.join_next().await {
            if joined.is_err() {
                self.failure.get_or_insert_with(|| {
                    io::Error::other("managed admin connection task failed")
                });
            }
        }
        while let Some(stream) = self.streams.join_next().await {
            if stream.is_err() {
                self.failure
                    .get_or_insert_with(|| io::Error::other("managed admin stream task failed"));
            }
        }
        while let Some(call) = self.calls.join_next().await {
            if call.is_err() {
                self.failure
                    .get_or_insert_with(|| io::Error::other("managed admin RPC task failed"));
            }
        }
        self.finished = true;
    }

    pub fn take_failure(&mut self) -> Option<io::Error> {
        assert!(
            self.finished && self.listener.is_none() && self.connections.is_empty(),
            "managed admin listener drains before extraction"
        );
        assert!(
            self.streams.is_empty() && self.calls.is_empty(),
            "managed admin stream and RPC originals drain before extraction"
        );
        self.failure.take()
    }
}

async fn serve_managed_h2<Io, P>(
    tls: Io,
    policy_rpc: Arc<NamespacePolicyRpc<P>>,
    entity_rpc: Arc<ManagedEntityRpc<P>>,
    retirement: ManagedAdminRetirement,
    streams: Tasks,
    cleanup: watch::Receiver<bool>,
) where
    Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    P: PolicyBackend,
{
    let policy_service = PolicyGateService {
        rpc: Arc::clone(&policy_rpc),
        retirement: retirement.clone(),
        inner: NamespacePolicyServiceServer::from_arc(policy_rpc)
            .max_decoding_message_size(MAX_REQUEST_BYTES)
            .max_encoding_message_size(admin_api::rpc::MAX_NATIVE_POLICY_REPLY_BYTES),
    };
    let entity_service = EntityGateService {
        rpc: Arc::clone(&entity_rpc),
        retirement,
        inner: EntityServiceServer::from_arc(entity_rpc)
            .max_decoding_message_size(MAX_REQUEST_BYTES)
            .max_encoding_message_size(MAX_REPLY_BYTES),
    };
    let service = tonic::service::Routes::new(policy_service)
        .add_service(entity_service)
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
        () = requested(cleanup) => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
        _ = &mut connection => {}
    }
}

#[derive(Clone)]
struct PolicyGateService<P: PolicyBackend> {
    rpc: Arc<NamespacePolicyRpc<P>>,
    retirement: ManagedAdminRetirement,
    inner: NamespacePolicyServiceServer<NamespacePolicyRpc<P>>,
}

impl<P: PolicyBackend> NamedService for PolicyGateService<P> {
    const NAME: &'static str = NamespacePolicyServiceServer::<NamespacePolicyRpc<P>>::NAME;
}

impl<P: PolicyBackend> Service<Request<Body>> for PolicyGateService<P> {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let rpc = Arc::clone(&self.rpc);
        let retirement = self.retirement.clone();
        let inner = self.inner.clone();
        Box::pin(async move {
            let metadata = MetadataMap::from_headers(request.headers().clone());
            let control = match request_control_from_metadata(&metadata) {
                Ok(control) => control,
                Err(status) => return Ok(status.into_http()),
            };
            if let Err(status) = reject_unsupported_encoding(request.headers()) {
                return Ok(status.into_http());
            }
            // Authenticate Bearer JWT before Tonic polls or decodes the request body.
            if let Err(status) = rpc.authenticate_namespace_root(&metadata) {
                return Ok(status.into_http());
            }
            let body_deadline = bounded_body_deadline(&control);
            let response = retirement
                .admit_and_run(control, async move {
                    let request = wrap_bounded_body(request, body_deadline);
                    match inner.oneshot(request).await {
                        Ok(response) => Ok(response),
                        Err(never) => match never {},
                    }
                })
                .await;
            Ok(response.unwrap_or_else(Status::into_http))
        })
    }
}

#[derive(Clone)]
struct EntityGateService<P: PolicyBackend> {
    rpc: Arc<ManagedEntityRpc<P>>,
    retirement: ManagedAdminRetirement,
    inner: EntityServiceServer<ManagedEntityRpc<P>>,
}

impl<P: PolicyBackend> NamedService for EntityGateService<P> {
    const NAME: &'static str = EntityServiceServer::<ManagedEntityRpc<P>>::NAME;
}

impl<P: PolicyBackend> Service<Request<Body>> for EntityGateService<P> {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let rpc = Arc::clone(&self.rpc);
        let retirement = self.retirement.clone();
        let inner = self.inner.clone();
        Box::pin(async move {
            let metadata = MetadataMap::from_headers(request.headers().clone());
            let control = match request_control_from_metadata(&metadata) {
                Ok(control) => control,
                Err(status) => return Ok(status.into_http()),
            };
            if let Err(status) = reject_unsupported_encoding(request.headers()) {
                return Ok(status.into_http());
            }
            if let Err(status) = rpc.authenticate_namespace_root(&metadata) {
                return Ok(status.into_http());
            }
            let body_deadline = bounded_body_deadline(&control);
            let response = retirement
                .admit_and_run(control, async move {
                    let request = wrap_bounded_body(request, body_deadline);
                    match inner.oneshot(request).await {
                        Ok(response) => Ok(response),
                        Err(never) => match never {},
                    }
                })
                .await;
            Ok(response.unwrap_or_else(Status::into_http))
        })
    }
}

fn reject_unsupported_encoding(headers: &hyper::HeaderMap) -> Result<(), Status> {
    if let Some(encoding) = headers.get("grpc-encoding")
        && encoding.as_bytes() != b"identity"
    {
        return Err(Status::unimplemented(
            "compressed gRPC requests unsupported",
        ));
    }
    Ok(())
}

fn bounded_body_deadline(control: &crate::RequestControl) -> Instant {
    let default_deadline = Instant::now() + BODY_DEADLINE;
    control
        .deadline()
        .map_or(default_deadline, |deadline| deadline.min(default_deadline))
}

fn wrap_bounded_body(request: Request<Body>, body_deadline: Instant) -> Request<Body> {
    request.map(|body| {
        Body::new(BoundedDeadlineBody {
            body,
            expiry: Box::pin(sleep_until(body_deadline)),
            prefix: [0u8; 5],
            prefix_len: 0,
            seen_bytes: 0,
            max_bytes: MAX_GRPC_FRAME_BYTES,
        })
    })
}

struct BoundedDeadlineBody {
    body: Body,
    expiry: Pin<Box<Sleep>>,
    prefix: [u8; 5],
    prefix_len: usize,
    seen_bytes: usize,
    max_bytes: usize,
}

impl HttpBody for BoundedDeadlineBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.expiry.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(Status::deadline_exceeded(
                "namespace policy request body deadline",
            ))));
        }
        match Pin::new(&mut this.body).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    if this.prefix_len < 5 {
                        let start = this.prefix_len;
                        let take = (5 - start).min(data.len());
                        this.prefix[start..start + take].copy_from_slice(&data[..take]);
                        this.prefix_len = start + take;
                        if this.prefix_len == 5 {
                            let declared = u32::from_be_bytes([
                                this.prefix[1],
                                this.prefix[2],
                                this.prefix[3],
                                this.prefix[4],
                            ]) as usize;
                            if declared > MAX_REQUEST_BYTES {
                                return Poll::Ready(Some(Err(Status::resource_exhausted(
                                    "namespace policy payload exceeds byte budget",
                                ))));
                            }
                        }
                    }
                    let next = this.seen_bytes.saturating_add(data.len());
                    if next > this.max_bytes {
                        return Poll::Ready(Some(Err(Status::resource_exhausted(
                            "namespace policy payload exceeds byte budget",
                        ))));
                    }
                    this.seen_bytes = next;
                }
                Poll::Ready(Some(Ok(frame)))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
}
