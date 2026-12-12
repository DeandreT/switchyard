//! Concrete TCP and WebSocket listener custody. Borrowers never own accepted tasks.

use std::{
    any::Any,
    error::Error,
    fmt,
    future::Future,
    io,
    net::SocketAddr,
    panic::{AssertUnwindSafe, resume_unwind},
    sync::Arc,
    time::Duration,
};

use amqp::ServerConnection;
use futures_util::FutureExt;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{Id, JoinError},
    time::{Instant, timeout_at},
};
use tracing::debug;

use super::{
    AmqpListener, ConnectionAuthorization,
    connection_custody::{ConnectionCustody, ConnectionTaskExit, wait_for_retirement},
    serve_managed_connection,
};
use crate::{Broker, authorization::SharedAccessSaslAcceptor, websocket::accept_amqp_websocket};

mod connection_family;
#[cfg(test)]
mod deadline_tests;
#[cfg(test)]
mod jwt_tests;
#[cfg(test)]
mod tcp_tests;
#[cfg(test)]
mod test_support;
#[cfg(all(test, feature = "workload-tls"))]
pub(crate) mod workload_tests;
#[cfg(test)]
mod wss_tests;

use connection_family::{AdmittedConnectionTask, ConnectionFamily, FamilyFailures, PreparedTask};

type PanicPayload = Box<dyn Any + Send>;
type Primary = std::thread::Result<io::Result<()>>;

/// Private evidence of successful TLS admission of the stream passed onward.
/// Only this module's TLS handshake branches can construct it; configuring a
/// listener, accepting AMQP elsewhere, or peer input cannot mint this proof.
pub(crate) struct TlsAdmission(());

// Travels with exactly the stream admitted here, including through WSS upgrade.
struct TransportAdmission {
    tls: Option<TlsAdmission>,
    #[cfg(feature = "workload-tls")]
    workload: Option<crate::workload::WorkloadPeer>,
}

impl TransportAdmission {
    fn new(tls: Option<TlsAdmission>) -> Self {
        Self {
            tls,
            #[cfg(feature = "workload-tls")]
            workload: None,
        }
    }
    fn deadline(&self, original: Instant) -> Instant {
        #[cfg(feature = "workload-tls")]
        if let Some(peer) = &self.workload {
            return original.min(peer.deadline());
        }
        original
    }
    fn live(&self) -> bool {
        #[cfg(feature = "workload-tls")]
        if let Some(peer) = &self.workload {
            return peer.is_live();
        }
        true
    }
    async fn expired(&self) {
        #[cfg(feature = "workload-tls")]
        if let Some(peer) = &self.workload {
            return peer.expired().await;
        }
        std::future::pending().await
    }
}

enum PumpExit {
    Retired,
    Accept(io::Error),
}

#[derive(Clone, Copy)]
enum Binding {
    Tcp,
    WebSocket,
}

/// Requests retirement only; this capability does not certify completed joins.
#[derive(Clone)]
pub struct AmqpListenerRetirement {
    requested: watch::Sender<bool>,
}

impl AmqpListenerRetirement {
    fn new() -> Self {
        let (requested, _) = watch::channel(false);
        Self { requested }
    }

    /// Requests that the owner stop admission and retire accepted connections.
    pub fn request(&self) {
        self.requested.send_replace(true);
    }

    fn is_requested(&self) -> bool {
        *self.requested.borrow()
    }

    fn observer(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        wait_for_retirement(self.requested.subscribe())
    }
}

/// The selected original listener failure, with its origin preserved.
pub enum AmqpListenerFailure {
    Accept(io::Error),
    Join(JoinError),
    Returned(Box<dyn Error + Send + Sync>),
    MissingExit(Id),
}

impl fmt::Debug for AmqpListenerFailure {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Accept(error) => output.debug_tuple("Accept").field(error).finish(),
            Self::Join(error) => output.debug_tuple("Join").field(error).finish(),
            Self::Returned(error) => output.debug_tuple("Returned").field(error).finish(),
            Self::MissingExit(id) => output.debug_tuple("MissingExit").field(id).finish(),
        }
    }
}

impl fmt::Display for AmqpListenerFailure {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Accept(error) => write!(output, "listener accept failed: {error}"),
            Self::Join(error) => write!(output, "original connection task failed: {error}"),
            Self::Returned(error) => write!(output, "connection ended: {error}"),
            Self::MissingExit(id) => {
                write!(
                    output,
                    "original connection task {id} completed without its typed result"
                )
            }
        }
    }
}

impl Error for AmqpListenerFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Accept(error) => Some(error),
            Self::Join(error) => Some(error),
            Self::Returned(error) => Some(&**error),
            Self::MissingExit(_) => None,
        }
    }
}

/// Extracted once, only after the retained listener and its task family drain.
pub enum AmqpListenerExit {
    Complete(Result<(), AmqpListenerFailure>),
    ReportOnly(PanicPayload),
}

struct PreparedConnection<B> {
    bridge: PreparedTask,
    config: AmqpListener<B>,
}

/// Retains one TCP listener and the original accepted connection task family.
pub struct AmqpListenerService<B> {
    config: AmqpListener<B>,
    binding: Binding,
    listener: Option<TcpListener>,
    retirement: AmqpListenerRetirement,
    accepted: Option<(TcpStream, SocketAddr, Instant)>,
    prepared: Option<PreparedConnection<B>>,
    receipt: Option<AdmittedConnectionTask>,
    family: ConnectionFamily,
    primary: Option<Primary>,
    finished: bool,
    extracted: bool,
}

impl<B: Broker> AmqpListenerService<B> {
    pub(super) fn new(config: AmqpListener<B>, listener: TcpListener) -> Self {
        Self {
            config,
            binding: Binding::Tcp,
            listener: Some(listener),
            retirement: AmqpListenerRetirement::new(),
            accepted: None,
            prepared: None,
            receipt: None,
            family: ConnectionFamily::new(),
            primary: None,
            finished: false,
            extracted: false,
        }
    }

    pub(super) fn new_wss(config: AmqpListener<B>, listener: TcpListener) -> Self {
        Self {
            binding: Binding::WebSocket,
            ..Self::new(config, listener)
        }
    }

    /// Returns a request-only handle for this original listener owner.
    pub fn retirement_handle(&self) -> AmqpListenerRetirement {
        self.retirement.clone()
    }

    /// Read-only admission fence; observing it cannot keep the sender alive.
    pub fn retirement_signal(&self) -> watch::Receiver<bool> {
        self.retirement.requested.subscribe()
    }

    /// Outer None is plain TCP; a TLS listener may lack observable bounds.
    pub fn listener_validity(&self) -> Option<Option<(u64, u64)>> {
        #[cfg(feature = "workload-tls")]
        if let Some(endpoint) = &self.config.workload_endpoint {
            return Some(endpoint.listener_validity());
        }
        self.config
            .tls_acceptor
            .as_ref()
            .map(|_| self.config.tls_validity)
    }

    /// Records terminal admission without extracting errors or draining tasks.
    /// Call `finish` before `take_exit`; cancellation preserves this owner.
    pub async fn serve(&mut self) {
        if self.primary.is_some() || self.retirement.is_requested() {
            return;
        }
        let exit = AssertUnwindSafe(self.pump()).catch_unwind().await;
        assert!(self.primary.is_none(), "one original listener primary");
        self.primary = match exit {
            Ok(PumpExit::Retired) => None,
            Ok(PumpExit::Accept(error)) => Some(Ok(Err(error))),
            Err(payload) => Some(Err(payload)),
        };
    }

    async fn pump(&mut self) -> PumpExit {
        let retired = self.retirement.observer();
        tokio::pin!(retired);
        loop {
            if self.retirement.is_requested() {
                return PumpExit::Retired;
            }
            if self.receipt.is_some() {
                self.adopt_receipt();
                #[cfg(test)]
                self.checkpoint(test_support::Point::Adopted).await;
                continue;
            }
            if self.accepted.is_some() {
                if self.prepared.is_none() {
                    let config = AmqpListener {
                        broker: self.config.broker.clone(),
                        namespace: self.config.namespace.clone(),
                        container_id: self.config.container_id.clone(),
                        tls_acceptor: self.config.tls_acceptor.clone(),
                        tls_validity: self.config.tls_validity,
                        #[cfg(feature = "workload-tls")]
                        workload_endpoint: self.config.workload_endpoint.clone(),
                        shared_access_authentication: self
                            .config
                            .shared_access_authentication
                            .clone(),
                        max_connections: self.config.max_connections,
                        local_queue_transactions: self.config.local_queue_transactions,
                        placement_group_transactions: self.config.placement_group_transactions,
                        admission_timeout: self.config.admission_timeout,
                    };
                    self.prepared = Some(PreparedConnection {
                        bridge: PreparedTask::new(),
                        config,
                    });
                }
                #[cfg(test)]
                self.checkpoint(test_support::Point::Prepared).await;
                if self.retirement.is_requested() {
                    return PumpExit::Retired;
                }
                let (stream, peer, deadline) = match self.accepted.take() {
                    Some(packet) => packet,
                    None => unreachable!("prepared accepted socket"),
                };
                let PreparedConnection { bridge, config } = match self.prepared.take() {
                    Some(prepared) => prepared,
                    None => unreachable!("prepared original connection context"),
                };
                let task_retirement = bridge.retirement();
                self.receipt = Some(bridge.spawn(
                    peer,
                    serve_binding_task(stream, config, task_retirement, self.binding, deadline),
                ));
                self.finished = false;
                #[cfg(test)]
                self.checkpoint(test_support::Point::ReceiptCached).await;
                continue;
            }
            let admits = self.admits();
            #[cfg(test)]
            if !admits {
                self.checkpoint(test_support::Point::Saturated).await;
            }
            tokio::select! {
                biased;
                () = &mut retired => return PumpExit::Retired,
                true = self.family.next(), if !self.family.is_empty() => {
                    #[cfg(test)]
                    self.checkpoint(test_support::Point::Reaped).await;
                },
                // At capacity the listener is not polled, so new peers wait in
                // the OS backlog instead of being accepted and closed.
                packet = async {
                    match self.listener.as_ref() {
                        Some(listener) => listener.accept().await,
                        None => unreachable!("active listener is retained"),
                    }
                }, if admits => {
                    // The one admission budget starts here, at accept.
                    self.accepted = Some(match packet {
                        Ok((stream, peer)) => {
                            (stream, peer, admission_deadline(self.config.admission_timeout))
                        }
                        Err(error) => return PumpExit::Accept(error),
                    });
                    #[cfg(test)]
                    self.checkpoint(test_support::Point::Accepted).await;
                    let peer = match self.accepted.as_ref() {
                        Some((_, peer, _)) => peer,
                        None => unreachable!("accepted socket cached before diagnostics"),
                    };
                    debug!(%peer, "connection accepted");
                },
            }
        }
    }

    /// Live sockets this owner holds: a staged accepted socket, a cached
    /// receipt, and adopted originals until their `JoinHandle` is reaped.
    fn occupied(&self) -> usize {
        self.family.len()
            + usize::from(self.accepted.is_some())
            + usize::from(self.receipt.is_some())
    }

    fn admits(&self) -> bool {
        self.config
            .max_connections
            .is_none_or(|limit| self.occupied() < limit.get())
    }

    fn adopt_receipt(&mut self) {
        if let Some(receipt) = self.receipt.take() {
            self.family.adopt(receipt);
            self.finished = false;
        }
    }

    /// Retires admission and joins originals; a cancelled borrower may retry.
    pub async fn finish(&mut self) {
        self.retirement.request();
        self.listener = None;
        self.accepted = None;
        self.prepared = None;
        if let Some(receipt) = self.receipt.as_ref() {
            receipt.retirement.request();
        }
        self.adopt_receipt();
        self.family.retire();
        self.family.finish().await;
        self.finished = true;
    }

    /// Moves one terminal outcome after drain. Genuine primary panics resume.
    /// A second extraction returns `None`, including after a resumed panic.
    pub fn take_exit(&mut self) -> Option<AmqpListenerExit> {
        assert!(
            self.finished && self.listener.is_none(),
            "listener drains before extraction"
        );
        assert!(
            self.accepted.is_none() && self.prepared.is_none() && self.receipt.is_none(),
            "accepted socket and original task receipt drain before extraction"
        );
        self.family.assert_drained();
        if self.extracted {
            return None;
        }
        self.extracted = true;
        Some(resolve_terminal(
            self.primary.take(),
            self.family.take_failures(),
        ))
    }

    #[cfg(test)]
    async fn checkpoint(&self, point: test_support::Point) {
        let facts = test_support::Facts {
            point,
            occupied: self.occupied(),
            accepted: self.accepted.is_some(),
            receipt: self.receipt.as_ref().map(|receipt| receipt.id),
            pending: self.family.pending_ids(),
            reaped: self.family.reaped_id(),
            finished: self.family.finished_ids(),
        };
        test_support::checkpoint(facts).await;
    }
}

fn resolve_terminal(primary: Option<Primary>, failures: FamilyFailures) -> AmqpListenerExit {
    match primary {
        Some(Err(payload)) => resume_unwind(payload),
        Some(Ok(Err(error))) => {
            return AmqpListenerExit::Complete(Err(AmqpListenerFailure::Accept(error)));
        }
        Some(Ok(Ok(()))) | None => {}
    }
    if let Some(error) = failures.join {
        return AmqpListenerExit::Complete(Err(AmqpListenerFailure::Join(error)));
    }
    if let Some(error) = failures.returned {
        return AmqpListenerExit::Complete(Err(AmqpListenerFailure::Returned(error)));
    }
    if let Some(id) = failures.missing {
        return AmqpListenerExit::Complete(Err(AmqpListenerFailure::MissingExit(id)));
    }
    if let Some(payload) = failures.report.or(failures.diagnostic) {
        return AmqpListenerExit::ReportOnly(payload);
    }
    AmqpListenerExit::Complete(Ok(()))
}

pub(super) fn legacy_result(exit: AmqpListenerExit) -> io::Result<()> {
    match exit {
        AmqpListenerExit::Complete(Err(AmqpListenerFailure::Accept(error))) => Err(error),
        AmqpListenerExit::Complete(_) | AmqpListenerExit::ReportOnly(_) => Ok(()),
    }
}

/// The admission deadline `budget` after now; an unrepresentable instant
/// saturates to a far one rather than panicking.
fn admission_deadline(budget: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(budget)
        .unwrap_or_else(|| now + Duration::from_secs(60 * 60 * 24 * 365 * 30))
}

/// Runs one pre-Open stage against the connection's remaining admission budget.
async fn before_deadline<T, E: From<io::Error>>(
    deadline: Instant,
    stage: Stage,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    match timeout_at(deadline, future).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, stage.expired()).into()),
    }
}

async fn serve_binding_task<B: Broker>(
    stream: TcpStream,
    mut config: AmqpListener<B>,
    retirement: AmqpListenerRetirement,
    binding: Binding,
    deadline: Instant,
) -> ConnectionTaskExit {
    let loopback_tcp = matches!(binding, Binding::Tcp)
        && stream
            .local_addr()
            .is_ok_and(|addr| addr.ip().is_loopback())
        && stream.peer_addr().is_ok_and(|addr| addr.ip().is_loopback());
    config.local_queue_transactions &= loopback_tcp;
    config.placement_group_transactions &= loopback_tcp;
    #[cfg(feature = "workload-tls")]
    if let Some(endpoint) = config.workload_endpoint.clone() {
        config.local_queue_transactions = false;
        config.placement_group_transactions = false;
        return serve_workload_task(stream, config, retirement, binding, deadline, endpoint).await;
    }
    match binding {
        Binding::Tcp => serve_tcp_task(stream, config, retirement, deadline).await,
        Binding::WebSocket => serve_wss_task(stream, config, retirement, deadline).await,
    }
}

async fn serve_wss_task<B: Broker>(
    stream: TcpStream,
    config: AmqpListener<B>,
    retirement: AmqpListenerRetirement,
    deadline: Instant,
) -> ConnectionTaskExit {
    match config.tls_acceptor.clone() {
        Some(acceptor) => {
            let handshake = before_deadline(deadline, Stage::Tls, acceptor.accept(stream));
            match until_retired(&retirement, handshake, Stage::Tls).await {
                Some(Ok(stream)) => {
                    serve_wss_stream(
                        stream,
                        config,
                        retirement,
                        deadline,
                        TransportAdmission::new(Some(TlsAdmission(()))),
                    )
                    .await
                }
                Some(Err(error)) => ConnectionTaskExit::Complete(Err(error.into())),
                None => ConnectionTaskExit::Complete(Ok(())),
            }
        }
        None => {
            serve_wss_stream(
                stream,
                config,
                retirement,
                deadline,
                TransportAdmission::new(None),
            )
            .await
        }
    }
}

async fn serve_wss_stream<Io, B>(
    stream: Io,
    config: AmqpListener<B>,
    retirement: AmqpListenerRetirement,
    deadline: Instant,
    admission: TransportAdmission,
) -> ConnectionTaskExit
where
    Io: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    B: Broker,
{
    let deadline = admission.deadline(deadline);
    let upgrade = before_deadline(deadline, Stage::Upgrade, accept_amqp_websocket(stream));
    match until_admitted(&retirement, &admission, upgrade, Stage::Upgrade).await {
        Some(Ok(stream)) => {
            serve_retained_connection(stream, config, retirement, deadline, admission).await
        }
        Some(Err(error)) => ConnectionTaskExit::Complete(Err(error.into())),
        None => ConnectionTaskExit::Complete(Ok(())),
    }
}

async fn serve_tcp_task<B: Broker>(
    stream: TcpStream,
    config: AmqpListener<B>,
    retirement: AmqpListenerRetirement,
    deadline: Instant,
) -> ConnectionTaskExit {
    match config.tls_acceptor.clone() {
        Some(acceptor) => {
            let handshake = before_deadline(deadline, Stage::Tls, acceptor.accept(stream));
            match until_retired(&retirement, handshake, Stage::Tls).await {
                Some(Ok(stream)) => {
                    serve_retained_connection(
                        stream,
                        config,
                        retirement,
                        deadline,
                        TransportAdmission::new(Some(TlsAdmission(()))),
                    )
                    .await
                }
                Some(Err(error)) => ConnectionTaskExit::Complete(Err(error.into())),
                None => ConnectionTaskExit::Complete(Ok(())),
            }
        }
        None => {
            serve_retained_connection(
                stream,
                config,
                retirement,
                deadline,
                TransportAdmission::new(None),
            )
            .await
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Tls,
    Upgrade,
    Protocol,
}

impl Stage {
    fn expired(self) -> &'static str {
        match self {
            Self::Tls => "the admission deadline passed during the TLS handshake",
            Self::Upgrade => "the admission deadline passed during the WebSocket upgrade",
            Self::Protocol => "the admission deadline passed before AMQP Open completed",
        }
    }
}

async fn until_retired<F: Future>(
    retirement: &AmqpListenerRetirement,
    future: F,
    stage: Stage,
) -> Option<F::Output> {
    #[cfg(test)]
    let future = test_support::ObservedPending::new(future, stage);
    #[cfg(not(test))]
    let _ = stage;
    tokio::select! {
        biased;
        () = retirement.observer() => None,
        result = future => Some(result),
    }
}

async fn until_admitted<T, E: From<io::Error>>(
    retirement: &AmqpListenerRetirement,
    admission: &TransportAdmission,
    future: impl Future<Output = Result<T, E>>,
    stage: Stage,
) -> Option<Result<T, E>> {
    tokio::select! {
        biased;
        () = admission.expired() => Some(Err(io::Error::new(io::ErrorKind::PermissionDenied, "workload connection lease expired").into())),
        result = until_retired(retirement, future, stage) => result,
    }
}

#[cfg(feature = "workload-tls")]
async fn serve_workload_task<B: Broker>(
    stream: TcpStream,
    config: AmqpListener<B>,
    retirement: AmqpListenerRetirement,
    binding: Binding,
    deadline: Instant,
    endpoint: auth::workload::PreparedWorkloadTls,
) -> ConnectionTaskExit {
    let handshake = endpoint.accept_before(stream, deadline);
    let stream = match until_retired(&retirement, handshake, Stage::Tls).await {
        Some(Ok(stream)) => stream,
        Some(Err(error)) => return ConnectionTaskExit::Complete(Err(error.into())),
        None => return ConnectionTaskExit::Complete(Ok(())),
    };
    // Both the strong peer proof and the JWT encryption proof come only from
    // this endpoint's actual successful handshake of the SAME retained stream.
    let workload = crate::workload::WorkloadPeer::from_admitted(endpoint, &stream);
    let admission = TransportAdmission {
        tls: Some(TlsAdmission(())),
        workload,
    };
    match binding {
        Binding::Tcp => {
            serve_retained_connection(stream, config, retirement, deadline, admission).await
        }
        Binding::WebSocket => {
            serve_wss_stream(stream, config, retirement, deadline, admission).await
        }
    }
}

async fn serve_retained_connection<Io, B>(
    stream: Io,
    config: AmqpListener<B>,
    retirement: AmqpListenerRetirement,
    deadline: Instant,
    mut admission: TransportAdmission,
) -> ConnectionTaskExit
where
    Io: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    B: Broker,
{
    let sasl = config
        .shared_access_authentication
        .as_ref()
        .map(SharedAccessSaslAcceptor::new);
    let authenticator = sasl
        .as_ref()
        .map(|sasl| Arc::new(sasl.clone()) as Arc<dyn amqp::SaslAuthenticator>);
    let reject_management_dispositions = config.placement_group_transactions;
    let transactions = if config.placement_group_transactions {
        if authenticator.is_some()
            && let Some(placement) = config.broker.transaction_placement()
            && placement.namespace() == &config.namespace
        {
            Some(Arc::new(crate::transaction::Registry::new_placement_group(
                placement,
            )))
        } else {
            None
        }
    } else {
        (config.local_queue_transactions
            && authenticator.is_some()
            && config.broker.supports_queue_transactions())
        .then(|| Arc::new(crate::transaction::Registry::new(config.namespace.clone())))
    };
    let deadline = admission.deadline(deadline);
    let accepted = until_admitted(
        &retirement,
        &admission,
        // SASL and Open share the budget that TLS and any upgrade drew from.
        ServerConnection::accept_before_with_transactions(
            stream,
            config.container_id,
            authenticator,
            deadline,
            transactions.is_some(),
        ),
        Stage::Protocol,
    )
    .await;
    let connection = match accepted {
        Some(Ok(connection)) => connection,
        Some(Err(error)) => return ConnectionTaskExit::Complete(Err(error.into())),
        None => return ConnectionTaskExit::Complete(Ok(())),
    };
    let mut custody = ConnectionCustody::new(connection);
    let management = crate::management::ConnectionManagement::with_transaction_policy(
        transactions.clone(),
        reject_management_dispositions,
    );
    let primary = AssertUnwindSafe(async {
        #[cfg(test)]
        test_support::native_accepted();
        let request = custody.request_handle();
        // A returned native connection is already in custody even if expiry or
        // a reporting/diagnostic frontier overtook its final admission.
        if !admission.live() { request.request(); return Ok(()); }
        let authorization = config.shared_access_authentication.map(|config| {
            let grant = sasl.as_ref().and_then(SharedAccessSaslAcceptor::grant);
            #[cfg(feature = "workload-tls")]
            { ConnectionAuthorization::new_for_workload_transport(config, grant, admission.tls.take(), admission.workload.clone()) }
            #[cfg(not(feature = "workload-tls"))]
            { ConnectionAuthorization::new_for_transport(config, grant, admission.tls.take()) }
        });
        let broker = match authorization
            .as_ref()
            .and_then(|authorization| authorization.managed_connection_actor())
        {
            Some(managed_actor) => config.broker.for_managed_connection(managed_actor),
            None => config.broker,
        };
        #[cfg(feature = "workload-tls")]
        let broker = crate::workload::LeaseBroker::new(broker, admission.workload.clone());
        tokio::select! {
            biased;
            () = admission.expired() => { request.request(); Ok(()) },
            () = retirement.observer() => {
                request.request();
                Ok(())
            },
            () = async {
                if let Some(transactions) = transactions.as_deref() {
                    transactions.expire_while_open().await;
                }
                std::future::pending().await
            } => unreachable!("lease maintenance runs until connection exit"),
            primary = serve_managed_connection(&mut custody, config.namespace, broker, authorization, management) => primary,
        }
    }).catch_unwind().await;
    if let Some(transactions) = transactions {
        transactions.close();
    }
    custody.record_primary(primary);
    custody.finish().await;
    custody.finish_exit()
}
