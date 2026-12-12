//! The AMQP acceptor: connections in, commands out.
//!
//! One task per connection, session, and link. A link holds no broker state of
//! its own — a lock token it is carrying is the broker's, and if the link dies
//! holding one, the lock simply expires and the message is redelivered. That is
//! what makes an abrupt disconnect safe.

use std::{
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::Arc,
    time::Duration,
};

#[cfg(test)]
use amqp::ServerConnection;
use amqp::{
    AmqpError, EngineError, Error as AmqpProtocolError, ErrorCondition, Fields, Receiver, Role,
    ServerSession,
};
use auth::{Permission, ResourceScope};
use domain::{
    AcceptedSession, CommandKind, CommandOutcome, EntityBinding, EntityPath, NamespaceName,
};
use futures_util::FutureExt;
use rustls::ServerConfig;
use serde_amqp::{Value, primitives::Symbol};
#[cfg(test)]
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tracing::debug;

#[cfg(test)]
use crate::authorization::SharedAccessSaslAcceptor;
use crate::{
    Attachment, Broker, BrokerRejection, IncomingMessages, ProtocolError,
    SharedAccessAuthentication,
    authorization::ConnectionAuthorization,
    management::{ConnectionManagement, SessionRegistration},
    parse_attachment,
};

mod attachments;
pub(crate) mod connection_custody;
mod connection_session_family;
pub(crate) mod control_attachment_custody;
mod ingress;
pub(super) mod service;
pub(crate) mod session_custody;
mod settlement;
mod transaction_link;

pub(crate) use transaction_link::refusal_error;

use attachments::{EntityAdmissionExit, serve_entity_attachment_into_family};
#[cfg(test)]
use connection_custody::ConnectionTaskExit;
use connection_custody::{ConnectionCustody, ConnectionRetirementRequest, NativePacket, PumpPoint};
use ingress::SendIntake;
use ingress::custody::{NativeSend, PumpPoint as SendPumpPoint, SendCustody};
use session_custody::{SessionCustody, SessionPumpExit, SessionPumpResult, SessionTaskExit};

const LOCKED_UNTIL_UTC_PROPERTY: &str = "com.microsoft:locked-until-utc";
const DOTNET_UNIX_EPOCH_TICKS: u64 = 621_355_968_000_000_000;
const DOTNET_TICKS_PER_MILLISECOND: u64 = 10_000;

/// The aggregate admission budget a listener applies unless configured.
pub const DEFAULT_ADMISSION_TIMEOUT: Duration = Duration::from_secs(60);

pub struct AmqpListener<B> {
    broker: B,
    namespace: NamespaceName,
    container_id: String,
    tls_acceptor: Option<TlsAcceptor>,
    tls_validity: Option<(u64, u64)>,
    #[cfg(feature = "workload-tls")]
    workload_endpoint: Option<auth::workload::PreparedWorkloadTls>,
    shared_access_authentication: Option<SharedAccessAuthentication>,
    local_queue_transactions: bool,
    placement_group_transactions: bool,
    max_connections: Option<NonZeroUsize>,
    admission_timeout: Duration,
}

impl<B: Broker> AmqpListener<B> {
    /// A listener with no live-socket limit; see `with_max_connections`. Its
    /// admission budget is `DEFAULT_ADMISSION_TIMEOUT`; see
    /// `with_admission_timeout`.
    pub fn new(broker: B, namespace: NamespaceName) -> Self {
        Self {
            broker,
            namespace,
            container_id: String::from("switchyard"),
            tls_acceptor: None,
            tls_validity: None,
            #[cfg(feature = "workload-tls")]
            workload_endpoint: None,
            shared_access_authentication: None,
            local_queue_transactions: false,
            placement_group_transactions: false,
            max_connections: None,
            admission_timeout: DEFAULT_ADMISSION_TIMEOUT,
        }
    }

    /// Bounds the live sockets this listener holds at once.
    ///
    /// A socket counts from accept, through any TLS, WebSocket upgrade and
    /// AMQP/SASL handshake, until its original connection task is joined, not
    /// merely until its handler returns. At the limit the listener stops
    /// accepting, so new peers wait in the OS backlog rather than being
    /// accepted and closed. Without this call the listener is unbounded.
    pub fn with_max_connections(mut self, limit: NonZeroUsize) -> Self {
        self.max_connections = Some(limit);
        self
    }

    /// Bounds the time an accepted socket may take to become an open AMQP
    /// connection.
    ///
    /// One monotonic budget starts at accept and spans any TLS handshake,
    /// WebSocket upgrade, SASL exchange and AMQP Open; it is not reset between
    /// stages. On expiry the handshake is dropped, closing the socket, and the
    /// original connection task ends with a `TimedOut` error; any connection
    /// slot is released when that task is joined. No broker work starts before
    /// Open, and the budget no longer applies once Open completes.
    ///
    /// # Panics
    ///
    /// Panics if `timeout` is zero.
    pub fn with_admission_timeout(mut self, timeout: Duration) -> Self {
        assert!(!timeout.is_zero(), "the admission timeout is nonzero");
        self.admission_timeout = timeout;
        self
    }

    /// Secures accepted sockets before AMQP and SASL negotiation begin.
    pub fn with_tls(mut self, config: ServerConfig) -> Self {
        self.tls_validity = None;
        self.tls_acceptor = Some(TlsAcceptor::from(std::sync::Arc::new(config)));
        self
    }

    pub fn with_server_identity(self, identity: crate::ServerIdentity) -> Self {
        let (config, validity) = identity.into_parts();
        let mut listener = self.with_tls(config);
        listener.tls_validity = validity;
        listener
    }

    /// Freezes TLS/credential configuration after validating this listener's
    /// locally configured namespace. The resulting type cannot downgrade TLS.
    #[cfg(feature = "workload-tls")]
    pub fn with_workload_tls(
        mut self,
        endpoint: auth::workload::PreparedWorkloadTls,
    ) -> Result<crate::WorkloadAmqpListener<B>, crate::WorkloadListenerError> {
        use crate::WorkloadListenerError;
        if self.tls_acceptor.is_some() {
            return Err(WorkloadListenerError::ConflictingTls);
        }
        if crate::namespace_from_hostname(endpoint.namespace().host())
            .ok()
            .as_ref()
            != Some(&self.namespace)
        {
            return Err(WorkloadListenerError::NamespaceMismatch);
        }
        match &self.shared_access_authentication {
            Some(authentication)
                if authentication.audience_host() != endpoint.namespace().host() =>
            {
                return Err(WorkloadListenerError::NamespaceMismatch);
            }
            None if !endpoint.requires_client_certificate() => {
                return Err(WorkloadListenerError::AlternativeCredentialRequired);
            }
            None => {
                self.shared_access_authentication = Some(
                    SharedAccessAuthentication::new(
                        auth::SharedAccessPolicy::default(),
                        endpoint.namespace().host(),
                    )
                    .map_err(|_| WorkloadListenerError::NamespaceMismatch)?,
                );
            }
            Some(_) => {}
        }
        self.workload_endpoint = Some(endpoint);
        Ok(crate::workload::WorkloadAmqpListener::new(self))
    }

    /// Requires SASL MSSBCBS/ANONYMOUS plus CBS, or valid SASL PLAIN
    /// credentials, before entity links are accepted. A configured offline JWT
    /// policy is used only for this library's successfully TLS-admitted sockets;
    /// plaintext TCP and WebSocket connections continue to refuse JWT.
    pub fn with_shared_access_authentication(
        mut self,
        authentication: SharedAccessAuthentication,
    ) -> Self {
        self.shared_access_authentication = Some(authentication);
        self
    }

    /// Installs the standalone queue transaction coordinator on authenticated
    /// loopback TCP connections to a supporting local broker. Off by default.
    pub fn with_local_queue_transactions(mut self) -> Self {
        self.local_queue_transactions = true;
        self.placement_group_transactions = false;
        self
    }

    /// Installs the immutable placement-group transaction coordinator (#537 / V17)
    /// on authenticated loopback TCP connections to a fixed-group replicated
    /// broker without falling back to standalone local queue transactions.
    /// Also refuses management `com.microsoft:update-disposition` requests
    /// before broker dispatch on this isolated listener. Off by default.
    pub fn with_placement_group_transactions(mut self) -> Self {
        self.placement_group_transactions = true;
        self.local_queue_transactions = false;
        self
    }

    /// Accepts connections until the listener fails.
    ///
    /// A connection that fails takes only itself down: one client's protocol
    /// error is not the node's.
    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        let mut service = self.into_tcp_service(listener);
        service.serve().await;
        service.finish().await;
        match service.take_exit() {
            Some(exit) => service::legacy_result(exit),
            None => unreachable!("listener completion is extracted once"),
        }
    }

    /// Retains the listener and accepted tasks outside borrowed service calls.
    pub fn into_tcp_service(self, listener: TcpListener) -> service::AmqpListenerService<B> {
        service::AmqpListenerService::new(self, listener)
    }

    /// Accepts AMQP tunneled through the Service Bus WebSocket endpoint.
    ///
    /// TLS, when configured, is established before the HTTP upgrade. The
    /// broker process requires TLS for this transport; permitting an unwrapped
    /// stream here keeps the protocol binding independently testable.
    pub async fn serve_websockets(self, listener: TcpListener) -> std::io::Result<()> {
        let mut service = self.into_wss_service(listener);
        service.serve().await;
        service.finish().await;
        match service.take_exit() {
            Some(exit) => service::legacy_result(exit),
            None => unreachable!("listener completion is extracted once"),
        }
    }

    /// Retains the WebSocket listener and its original connection task family.
    pub fn into_wss_service(self, listener: TcpListener) -> service::AmqpListenerService<B> {
        service::AmqpListenerService::new_wss(self, listener)
    }
}

#[cfg(test)]
async fn serve_connection<Io, B>(
    stream: Io,
    container_id: String,
    namespace: NamespaceName,
    broker: B,
    shared_access_authentication: Option<SharedAccessAuthentication>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    Io: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    B: Broker,
{
    serve_connection_task(
        stream,
        container_id,
        namespace,
        broker,
        shared_access_authentication,
    )
    .await
    .into_result()
}

#[cfg(test)]
async fn serve_connection_task<Io, B>(
    stream: Io,
    container_id: String,
    namespace: NamespaceName,
    broker: B,
    shared_access_authentication: Option<SharedAccessAuthentication>,
) -> ConnectionTaskExit
where
    Io: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    B: Broker,
{
    let (connection, authorization) = match shared_access_authentication {
        Some(config) => {
            let sasl_acceptor = SharedAccessSaslAcceptor::new(&config);
            let connection = match ServerConnection::accept(
                stream,
                container_id,
                Some(Arc::new(sasl_acceptor.clone())),
            )
            .await
            {
                Ok(connection) => connection,
                Err(error) => return ConnectionTaskExit::Complete(Err(error.into())),
            };
            let authorization = ConnectionAuthorization::new(config, sasl_acceptor.grant());
            (connection, Some(authorization))
        }
        None => match ServerConnection::accept(stream, container_id, None).await {
            Ok(connection) => (connection, None),
            Err(error) => return ConnectionTaskExit::Complete(Err(error.into())),
        },
    };
    let mut custody = ConnectionCustody::new(connection);
    let result = AssertUnwindSafe(serve_open_connection(
        &mut custody,
        namespace,
        broker,
        authorization,
    ))
    .catch_unwind()
    .await;
    custody.record_primary(result);
    custody.finish().await;
    custody.finish_exit()
}

#[cfg(test)]
async fn serve_open_connection<B: Broker>(
    custody: &mut ConnectionCustody,
    namespace: NamespaceName,
    broker: B,
    authorization: Option<Arc<ConnectionAuthorization>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_managed_connection(
        custody,
        namespace,
        broker,
        authorization,
        ConnectionManagement::new(),
    )
    .await
}

async fn serve_managed_connection<B: Broker>(
    custody: &mut ConnectionCustody,
    namespace: NamespaceName,
    broker: B,
    authorization: Option<Arc<ConnectionAuthorization>>,
    management: Arc<ConnectionManagement>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let retired = custody.retirement_observer();
    tokio::pin!(retired);
    let mut awaiting_authorization = authorization.is_some();
    let timeout = authorization
        .as_ref()
        .map(|authorization| tokio::time::sleep(authorization.authorization_timeout()));
    tokio::pin!(timeout);

    loop {
        if custody.is_retired() {
            return Ok(());
        }
        let incoming = if awaiting_authorization {
            let authorization = authorization
                .as_ref()
                .expect("authorization is present while it is awaited");
            tokio::select! {
                biased;
                () = &mut retired => return Ok(()),
                () = connection_custody::pump_fault(PumpPoint::Intake) => unreachable!("connection fault checkpoint panics"),
                () = authorization.wait_for_grant() => {
                    awaiting_authorization = false;
                    continue;
                }
                () = async {
                    match timeout.as_mut().as_pin_mut() {
                        Some(timeout) => timeout.await,
                        None => std::future::pending().await,
                    }
                } => {
                    if custody.is_retired() { return Ok(()); }
                    custody.begin_close(Some(unauthorized_error(
                            "no CBS token was supplied before the authorization deadline",
                        )));
                    custody.observe_native().await;
                    #[cfg(test)]
                    connection_custody::packet_checkpoint().await;
                    match custody.take_packet() {
                        Some(NativePacket::Closed(result)) => result?,
                        None => {},
                        Some(NativePacket::Accepted(_)) => unreachable!("Close returns a Close packet"),
                    }
                    return Ok(());
                }
                incoming = custody.next_incoming_session() => incoming,
            }
        } else {
            tokio::select! {
                biased;
                () = &mut retired => return Ok(()),
                () = connection_custody::pump_fault(PumpPoint::Intake) => unreachable!("connection fault checkpoint panics"),
                incoming = custody.next_incoming_session() => incoming,
            }
        };
        let Some(incoming) = incoming else { break };
        if custody.is_retired() {
            return Ok(());
        }
        custody.begin_accept(incoming);
        custody.observe_native().await;
        #[cfg(test)]
        connection_custody::packet_checkpoint().await;
        if !custody.packet_ready() {
            assert!(
                custody.take_packet().is_none(),
                "retired unstarted acceptance has no fabricated packet"
            );
            return Ok(());
        }
        if custody.native_error_ready() {
            match custody.take_packet() {
                // End may overtake application acceptance, and the channel may
                // already belong to a newer Begin. That stale work is session-
                // scoped and must not close the replacement connection.
                Some(NativePacket::Accepted(Err(EngineError::RemoteDetached))) => continue,
                Some(NativePacket::Accepted(Err(error))) => return Err(error.into()),
                _ => unreachable!("acceptance retains its original native error"),
            }
        }
        connection_session_family::admit_session(
            custody,
            &namespace,
            &broker,
            &authorization,
            &management,
        )
        .await;
    }

    // The loop ends when the connection is closing. A client that closed first
    // still gets the answering close from the engine; reporting its hang-up as
    // this node's error would make every clean disconnect look like a failure.
    if custody.is_retired() {
        return Ok(());
    }
    custody.begin_close(None);
    custody.observe_native().await;
    #[cfg(test)]
    connection_custody::packet_checkpoint().await;
    match custody.take_packet() {
        Some(NativePacket::Closed(
            Ok(()) | Err(EngineError::RemoteClosed | EngineError::Stopped),
        ))
        | None => Ok(()),
        Some(NativePacket::Closed(Err(error))) => Err(error.into()),
        Some(NativePacket::Accepted(_)) => unreachable!("Close returns a Close packet"),
    }
}

#[cfg(test)]
async fn serve_session<B: Broker>(
    session: ServerSession,
    namespace: NamespaceName,
    broker: B,
    authorization: Option<Arc<ConnectionAuthorization>>,
    management: Arc<ConnectionManagement>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_session_with_retirement(session, namespace, broker, authorization, management, None).await
}

#[cfg(test)]
async fn serve_session_with_retirement<B: Broker>(
    session: ServerSession,
    namespace: NamespaceName,
    broker: B,
    authorization: Option<Arc<ConnectionAuthorization>>,
    management: Arc<ConnectionManagement>,
    retirement: Option<ConnectionRetirementRequest>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_session_task(
        session,
        namespace,
        broker,
        authorization,
        management,
        retirement,
    )
    .await
    .into_result()
}

pub(crate) async fn serve_session_task<B: Broker>(
    session: ServerSession,
    namespace: NamespaceName,
    broker: B,
    authorization: Option<Arc<ConnectionAuthorization>>,
    management: Arc<ConnectionManagement>,
    retirement: Option<ConnectionRetirementRequest>,
) -> SessionTaskExit {
    let mut custody = SessionCustody::new(session, retirement);
    let primary = AssertUnwindSafe(serve_session_pump(
        &mut custody,
        namespace,
        broker,
        authorization,
        management,
    ))
    .catch_unwind()
    .await;
    custody.record_primary(primary);
    custody.finish().await;
    custody.into_exit()
}

async fn serve_session_pump<B: Broker>(
    custody: &mut SessionCustody,
    namespace: NamespaceName,
    broker: B,
    authorization: Option<Arc<ConnectionAuthorization>>,
    management: Arc<ConnectionManagement>,
) -> SessionPumpResult {
    loop {
        let attach = custody.next_attach().await;
        let Some(attach) = attach else { break };
        if attach
            .target
            .as_ref()
            .and_then(amqp::Target::as_coordinator)
            .is_some()
        {
            let (session, pending_admitted, retirement) = custody.admission_parts();
            let context = control_attachment_custody::ControlContext {
                session,
                broker: &broker,
                namespace: &namespace,
                authorization: authorization.as_ref(),
                management: &management,
                retirement,
            };
            *pending_admitted =
                control_attachment_custody::serve_coordinator_attachment(context, attach).await?;
            if let Some((kind, id)) = custody.adopt_pending() {
                session_custody::adopted_checkpoint(kind, id).await;
            }
            continue;
        }
        let source_address = attach
            .source
            .as_ref()
            .and_then(|source| source.address.clone())
            .unwrap_or_default();
        let target_address = attach
            .target
            .as_ref()
            .and_then(|target| target.address.clone())
            .unwrap_or_default();

        let address = address_for_role(&attach.role, &source_address, &target_address);
        let normalized = crate::normalize_link_address(
            address,
            authorization
                .as_ref()
                .map(|authorization| authorization.audience_host()),
        );
        if (authorization.is_some()
            && (target_address == crate::CBS_NODE || source_address == crate::CBS_NODE))
            || normalized
                .as_ref()
                .is_ok_and(|address| management_entity(address).is_some())
        {
            let (session, pending_admitted, retirement) = custody.admission_parts();
            let context = control_attachment_custody::ControlContext {
                session,
                broker: &broker,
                namespace: &namespace,
                authorization: authorization.as_ref(),
                management: &management,
                retirement,
            };
            *pending_admitted =
                control_attachment_custody::serve_control_attachment(context, attach).await?;
            if let Some((kind, id)) = custody.adopt_pending() {
                session_custody::adopted_checkpoint(kind, id).await;
            }
            continue;
        }

        // The address has to be read before the attach is consumed. A client
        // sending names its entity in the target; one receiving names it in the
        // source. The other terminus may carry a generated link address.
        debug!(%address, ?attach, "accepting entity link");

        let (session, pending_admitted, retirement) = custody.admission_parts();
        let admission = serve_entity_attachment_into_family(
            session,
            &broker,
            &namespace,
            address,
            attach,
            authorization.as_ref(),
            &management,
            retirement,
            pending_admitted,
        )
        .await?;
        let adopted = custody.adopt_pending();
        if let EntityAdmissionExit::ReportOnly(payload) = admission {
            return Ok(SessionPumpExit::ReportOnly(payload));
        }
        if let Some((kind, id)) = adopted {
            session_custody::adopted_checkpoint(kind, id).await;
        }
    }
    Ok(SessionPumpExit::Complete)
}

#[derive(Clone)]
struct LinkAuthorization {
    connection: Arc<ConnectionAuthorization>,
    resource: ResourceScope,
    permission: Permission,
    pinned_binding: Option<(
        auth::policy_admin::BindingId,
        auth::policy_admin::BindingEpoch,
    )>,
}

struct ReceivingLinkProtocol {
    authority: crate::broker::ReceivingAuthority,
    authorization: Option<LinkAuthorization>,
    management: Arc<ConnectionManagement>,
    session_registration: Option<SessionRegistration>,
}

fn session_attach_properties(accepted: &AcceptedSession) -> Fields {
    let millis = accepted.lock.locked_until.as_millis();
    let ticks =
        DOTNET_UNIX_EPOCH_TICKS.saturating_add(millis.saturating_mul(DOTNET_TICKS_PER_MILLISECOND));
    let mut properties = Fields::new();
    properties.insert(
        Symbol::from(LOCKED_UNTIL_UTC_PROPERTY),
        Value::Long(i64::try_from(ticks).unwrap_or(i64::MAX)),
    );
    properties
}

impl LinkAuthorization {
    async fn ensure(&self) -> Result<(), AmqpProtocolError> {
        self.connection
            .authorize_resource_pinned(&self.resource, self.permission, self.pinned_binding)
            .await
            .map_err(|_| unauthorized_error("the link's authorization has expired"))
    }

    async fn wait_until_unauthorized(&self) {
        self.connection
            .wait_until_unauthorized_pinned(&self.resource, self.permission, self.pinned_binding)
            .await;
    }
}

/// The entity a link may attach to, or why it may not.
///
/// Queue and topic paths share the same wire shape; the domain decides which
/// one a plain path names. Subscription paths are unambiguous and are
/// canonicalized here so the SDK's `Subscriptions` spelling reaches the same
/// durable entity key as administration. Dead-letter addresses resolve to a
/// shadow only for receivers: the only way in is dead-lettering.
fn resolve_entity(address: &str, role: Role) -> Result<EntityPath, ProtocolError> {
    match parse_attachment(address)? {
        Attachment::Queue(entity) => Ok(entity),
        Attachment::DeadLetter(entity) if role == Role::Receiver => entity
            .dead_letter_queue()
            .map_err(|error| ProtocolError::InvalidAddress {
                address: address.to_owned(),
                detail: error.to_string(),
            }),
        Attachment::DeadLetter(entity) => Err(ProtocolError::InvalidAddress {
            address: address.to_owned(),
            detail: format!("the dead-letter queue of {entity} cannot be sent to"),
        }),
        Attachment::Subscription {
            topic,
            subscription,
        } if role == Role::Receiver => {
            topic
                .subscription(&subscription)
                .map_err(|error| ProtocolError::InvalidAddress {
                    address: address.to_owned(),
                    detail: error.to_string(),
                })
        }
        Attachment::Subscription { topic, .. } => Err(ProtocolError::InvalidAddress {
            address: address.to_owned(),
            detail: format!("subscriptions of topic {topic} cannot be sent to"),
        }),
        Attachment::SubscriptionDeadLetter {
            topic,
            subscription,
        } if role == Role::Receiver => topic
            .subscription(&subscription)
            .and_then(|entity| entity.dead_letter_queue())
            .map_err(|error| ProtocolError::InvalidAddress {
                address: address.to_owned(),
                detail: error.to_string(),
            }),
        Attachment::SubscriptionDeadLetter { topic, .. } => Err(ProtocolError::InvalidAddress {
            address: address.to_owned(),
            detail: format!("the dead-letter queue of a subscription of {topic} cannot be sent to"),
        }),
    }
}

fn address_for_role<'a>(role: &Role, source: &'a str, target: &'a str) -> &'a str {
    match role {
        Role::Sender => target,
        Role::Receiver => source,
    }
}

fn management_entity(address: &str) -> Option<Result<EntityPath, ProtocolError>> {
    const MANAGEMENT_SUFFIX: &str = "/$management";
    let split = address.len().checked_sub(MANAGEMENT_SUFFIX.len())?;
    let entity = address.get(..split)?;
    let suffix = address.get(split..)?;
    if !suffix.eq_ignore_ascii_case(MANAGEMENT_SUFFIX) {
        return None;
    }
    // Management links use the same well-known entity suffixes as data links.
    // In particular, the official .NET client spells the DLQ segment with
    // capitals here even though Switchyard's shadow key is canonicalized. The
    // management suffix itself is another case-insensitive identity segment.
    Some(resolve_entity(entity, Role::Receiver))
}

/// Drives a link the client sends on: every transfer becomes one send command.
#[cfg(test)]
async fn serve_sending_client<B: Broker>(
    receiver: Receiver,
    namespace: NamespaceName,
    entity: EntityPath,
    broker: B,
    authorization: Option<LinkAuthorization>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_sending_client_with_retirement(receiver, namespace, entity, broker, authorization, None)
        .await
}

#[cfg(test)]
async fn serve_sending_client_with_retirement<B: Broker>(
    receiver: Receiver,
    namespace: NamespaceName,
    entity: EntityPath,
    broker: B,
    authorization: Option<LinkAuthorization>,
    notice: Option<ConnectionRetirementRequest>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let binding = broker.bind_entity(namespace, entity).await?;
    serve_bound_sending_client_with_retirement(
        receiver,
        binding,
        false,
        broker,
        authorization,
        notice,
        None,
    )
    .await
}

async fn serve_bound_sending_client_with_retirement<B: Broker>(
    mut receiver: Receiver,
    binding: EntityBinding,
    has_transfer_destination: bool,
    broker: B,
    authorization: Option<LinkAuthorization>,
    notice: Option<ConnectionRetirementRequest>,
    transactions: Option<Arc<crate::transaction::Registry>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let detached = receiver.on_detach_owned();
    let retirement = async {
        tokio::select! {
            biased;
            () = detached => SendRetirement::Detached,
            () = async {
                match authorization.as_ref() {
                    Some(authorization) => authorization.wait_until_unauthorized().await,
                    None => std::future::pending().await,
                }
            } => SendRetirement::Unauthorized,
        }
    };
    tokio::pin!(retirement);
    loop {
        let received = tokio::select! {
            biased;
            exit = &mut retirement => {
                if matches!(exit, SendRetirement::Unauthorized) { close_sending_client(&receiver, notice.as_ref()).await?; }
                return Ok(());
            },
            received = receiver.recv() => received,
        };
        let delivery = match received {
            Ok(delivery) => delivery,
            // The engine already answered a remote Detach. A late local close
            // could detach a replacement link that reused this handle.
            Err(EngineError::RemoteClosed | EngineError::RemoteDetached | EngineError::Stopped) => {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        if let Some(authorization) = authorization.as_ref() {
            let prepared = tokio::select! {
                biased;
                exit = &mut retirement => Err(exit),
                prepared = authorization.ensure() => prepared.map_err(|_| SendRetirement::Unauthorized),
            };
            if let Err(exit) = prepared {
                if matches!(exit, SendRetirement::Unauthorized) {
                    close_sending_client(&receiver, notice.as_ref()).await?;
                }
                return Ok(());
            }
        }
        if let Some(transaction) = delivery.transaction() {
            let result = transaction_link::stage_send(
                &receiver,
                &delivery,
                &binding,
                has_transfer_destination,
                transactions.as_deref(),
                transaction,
                &broker,
            )
            .await;
            match result {
                Ok(()) if !delivery.is_settled() => continue,
                Ok(())
                | Err(
                    EngineError::RemoteDetached | EngineError::RemoteClosed | EngineError::Stopped,
                ) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        }
        let mut custody = SendCustody::default();
        let primary = AssertUnwindSafe(send_bound_delivery_pump(
            &receiver,
            &delivery,
            &binding,
            &broker,
            &mut custody,
            retirement.as_mut(),
        ))
        .catch_unwind()
        .await;
        if let Some(exit) =
            finish_send_with_retirement(&mut custody, primary, notice.as_ref()).await?
        {
            if matches!(exit, SendRetirement::Unauthorized) {
                close_sending_client(&receiver, notice.as_ref()).await?;
            }
            return Ok(());
        }
    }
}

#[cfg(test)]
async fn finish_send(
    custody: &mut SendCustody<'_>,
    primary: std::thread::Result<Result<Option<SendRetirement>, EngineError>>,
) -> Result<Option<SendRetirement>, EngineError> {
    finish_send_with_retirement(custody, primary, None).await
}

async fn finish_send_with_retirement(
    custody: &mut SendCustody<'_>,
    primary: std::thread::Result<Result<Option<SendRetirement>, EngineError>>,
    notice: Option<&ConnectionRetirementRequest>,
) -> Result<Option<SendRetirement>, EngineError> {
    if matches!(&primary, Err(_) | Ok(Err(_)))
        && let Some(notice) = notice
    {
        notice.request();
    }
    let cleanup = AssertUnwindSafe(custody.finish_with_retirement(notice))
        .catch_unwind()
        .await;
    let diagnostics = if cleanup.is_ok() {
        catch_unwind(AssertUnwindSafe(|| custody.report())).err()
    } else {
        None
    };
    let cleanup_panic = cleanup.err().or_else(|| custody.take_secondary());
    match primary {
        Err(payload) => resume_unwind(payload),
        Ok(Err(error)) => Err(error),
        Ok(Ok(exit)) => {
            if exit.is_some() {
                if let Some(payload) = cleanup_panic {
                    resume_unwind(payload);
                }
                return Ok(exit);
            }
            if let Some(error) = custody.take_native_error() {
                return Err(error);
            }
            if let Some(payload) = cleanup_panic.or(diagnostics) {
                resume_unwind(payload);
            }
            Ok(exit)
        }
    }
}

#[cfg(test)]
async fn send_delivery_pump<'a, B: Broker>(
    receiver: &'a Receiver,
    delivery: &'a amqp::Delivery,
    namespace: &'a NamespaceName,
    entity: &'a EntityPath,
    broker: &'a B,
    custody: &mut SendCustody<'a>,
    retirement: std::pin::Pin<&mut (impl std::future::Future<Output = SendRetirement> + Send)>,
) -> Result<Option<SendRetirement>, EngineError> {
    let binding = broker
        .bind_entity(namespace.clone(), entity.clone())
        .await
        .expect("test sender binding");
    // The actual command future in custody owns its binding clone.
    send_bound_delivery_pump(receiver, delivery, &binding, broker, custody, retirement).await
}

async fn send_bound_delivery_pump<'a, B: Broker>(
    receiver: &'a Receiver,
    delivery: &'a amqp::Delivery,
    binding: &EntityBinding,
    broker: &'a B,
    custody: &mut SendCustody<'a>,
    mut retirement: std::pin::Pin<&mut (impl std::future::Future<Output = SendRetirement> + Send)>,
) -> Result<Option<SendRetirement>, EngineError> {
    let control = crate::RequestControl::new();
    let (incoming, has_session) = match crate::message::read_incoming_publication(
        delivery.message_format(),
        delivery.message(),
        delivery.encoded_message(),
    ) {
        Ok(incoming) => incoming,
        Err(error) => {
            // The client's message, the client's fault: reject this transfer
            // and keep the link.
            custody.native = Some(NativeSend::new(receiver.reject(
                delivery,
                Some(error_for(AmqpError::InvalidField, error.to_string())),
            )));
            return observe_send_native(custody, retirement.as_mut()).await;
        }
    };

    let session_publication = has_session && binding.kind() == domain::EntityBindingKind::Topic;
    let (command, expected) = match incoming {
        IncomingMessages::Single(content) if session_publication => (
            CommandKind::PublishSessionContent {
                messages: vec![content],
            },
            SendOutcome::Single,
        ),
        IncomingMessages::Single(domain::MessageContent::AmqpTextIds(bytes))
            if has_session
                && binding.kind() == domain::EntityBindingKind::Queue
                && matches!(
                    crate::message::scheduled_enqueue_at(delivery.message()),
                    Ok(None)
                ) =>
        {
            (
                CommandKind::SendContent {
                    content: domain::MessageContent::AmqpQueueGroupId(bytes),
                },
                SendOutcome::Single,
            )
        }
        IncomingMessages::Single(content) => {
            (CommandKind::SendContent { content }, SendOutcome::Single)
        }
        IncomingMessages::Batch(messages) => {
            let count = messages.len();
            let command = if session_publication {
                CommandKind::PublishSessionContent { messages }
            } else {
                CommandKind::SendContentBatch { messages }
            };
            (command, SendOutcome::Batch(count))
        }
    };
    custody.expected = Some(expected);
    let binding = binding.clone();
    let submit_control = control.clone();
    custody.original = Some(SendIntake::with_control(control, async move {
        broker
            .submit_bound_with_control(binding, command, submit_control)
            .await
    }));
    ingress::custody::pump_checkpoint(SendPumpPoint::Prepared).await;
    let retired = tokio::select! {
        biased;
        exit = retirement.as_mut() => Some(exit),
        () = ingress::custody::pump_fault(SendPumpPoint::Send) => unreachable!("Send checkpoint panics"),
        _ = custody.original.as_mut().unwrap().observe() => None,
    };
    if let Some(retirement) = retired {
        if let Some(original) = custody.original.as_mut() {
            original.retire();
        }
        #[cfg(test)]
        let _ = SEND_INTAKE_RETIREMENT.try_with(|witness| witness.notify_one());
        return Ok(Some(retirement));
    }
    custody.capture_send();
    ingress::custody::pump_checkpoint(SendPumpPoint::Packet).await;
    let packet = custody.packet.as_ref().unwrap();
    debug_assert!(packet.started && !packet.retired);
    let outcome = packet.result.as_ref().expect("active Send was not retired");

    // Accepting only after the command committed is what makes the
    // acknowledgement mean the message is durable.
    custody.native = Some(match outcome {
        Ok(outcome) if expected.matches(outcome) => NativeSend::new(receiver.accept(delivery)),
        Ok(other) => NativeSend::new(receiver.reject(
            delivery,
            Some(error_for(
                AmqpError::InternalError,
                format!("send produced an unexpected outcome: {other:?}"),
            )),
        )),
        Err(rejection) => {
            NativeSend::new(receiver.reject(delivery, Some(rejection_error(rejection))))
        }
    });
    observe_send_native(custody, retirement.as_mut()).await
}

async fn observe_send_native(
    custody: &mut SendCustody<'_>,
    mut retirement: std::pin::Pin<&mut (impl std::future::Future<Output = SendRetirement> + Send)>,
) -> Result<Option<SendRetirement>, EngineError> {
    ingress::custody::pump_checkpoint(SendPumpPoint::NativePrepared).await;
    tokio::select! {
        biased;
        exit = retirement.as_mut() => return Ok(Some(exit)),
        () = ingress::custody::pump_fault(SendPumpPoint::Native) => unreachable!("native Send checkpoint panics"),
        _ = custody.native.as_mut().unwrap().observe() => {},
    }
    custody.capture_native();
    ingress::custody::pump_checkpoint(SendPumpPoint::NativePacket).await;
    if let Some(error) = custody.take_native_error() {
        return Err(error);
    }
    Ok(None)
}

async fn close_sending_client(
    receiver: &Receiver,
    notice: Option<&ConnectionRetirementRequest>,
) -> Result<(), EngineError> {
    let mut custody = SendCustody::default();
    custody.close = Some(NativeSend::new(receiver.close_with_error(
        unauthorized_error("the link's authorization has expired"),
    )));
    let primary = AssertUnwindSafe(async {
        ingress::custody::pump_checkpoint(SendPumpPoint::ClosePrepared).await;
        // Prefer observed original-link retirement to a new local auth Close.
        tokio::select! {
            biased;
            () = receiver.on_detach_owned() => return Ok(Some(SendRetirement::Detached)),
            () = ingress::custody::pump_fault(SendPumpPoint::Close) => unreachable!("Send Close checkpoint panics"),
            _ = custody.close.as_mut().unwrap().observe() => {},
        }
        custody.capture_close();
        ingress::custody::pump_checkpoint(SendPumpPoint::ClosePacket).await;
        if let Some(error) = custody.take_native_error() { return Err(error); }
        Ok(None)
    }).catch_unwind().await;
    finish_send_with_retirement(&mut custody, primary, notice).await?;
    Ok(())
}

enum SendRetirement {
    Detached,
    Unauthorized,
}

#[cfg(test)]
tokio::task_local! {
    static SEND_INTAKE_RETIREMENT: Arc<tokio::sync::Notify>;
}

#[derive(Clone, Copy)]
enum SendOutcome {
    Single,
    Batch(usize),
}

impl SendOutcome {
    fn matches(self, outcome: &CommandOutcome) -> bool {
        match (self, outcome) {
            (
                Self::Single,
                CommandOutcome::Sent { .. } | CommandOutcome::DuplicateSuppressed { .. },
            ) => true,
            (Self::Single, CommandOutcome::Published { sequences, .. }) => sequences.len() == 1,
            (Self::Batch(expected), CommandOutcome::BatchSent { sequences, stored }) => {
                sequences.len() == expected
                    && u32::try_from(expected).is_ok_and(|expected| *stored <= expected)
            }
            (Self::Batch(expected), CommandOutcome::Published { sequences, .. }) => {
                sequences.len() == expected
            }
            _ => false,
        }
    }
}

fn error_for(condition: AmqpError, description: String) -> AmqpProtocolError {
    AmqpProtocolError::new(condition, description, None)
}

fn unauthorized_error(description: impl Into<String>) -> AmqpProtocolError {
    error_for(AmqpError::UnauthorizedAccess, description.into())
}

/// The wire error a broker rejection becomes, carrying the condition an SDK
/// keys its behaviour off.
fn rejection_error(rejection: &BrokerRejection) -> AmqpProtocolError {
    AmqpProtocolError::new(
        ErrorCondition::Custom(Symbol::from(rejection.condition())),
        rejection.to_string(),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_resolve_by_role() {
        assert_eq!(
            resolve_entity("orders", Role::Sender)
                .expect("a queue accepts senders")
                .as_str(),
            "orders"
        );
        // The dead-letter address is a real queue for a receiver and a refusal
        // for a sender: the only way in is dead-lettering.
        assert_eq!(
            resolve_entity("orders/$deadletterqueue", Role::Receiver)
                .expect("the shadow queue accepts receivers")
                .as_str(),
            "orders/$deadletterqueue"
        );
        assert!(resolve_entity("orders/$deadletterqueue", Role::Sender).is_err());
        assert_eq!(
            resolve_entity("billing/Subscriptions/accounting", Role::Receiver)
                .expect("a subscription accepts receivers")
                .as_str(),
            "billing/subscriptions/accounting"
        );
        assert_eq!(
            resolve_entity(
                "billing/Subscriptions/accounting/$DeadLetterQueue",
                Role::Receiver,
            )
            .expect("a subscription dead-letter queue accepts receivers")
            .as_str(),
            "billing/subscriptions/accounting/$deadletterqueue"
        );
        assert!(resolve_entity("billing/Subscriptions/accounting", Role::Sender).is_err());
        assert!(
            resolve_entity(
                "billing/Subscriptions/accounting/$DeadLetterQueue",
                Role::Sender,
            )
            .is_err()
        );
    }

    #[test]
    fn maximum_topic_and_subscription_components_resolve_with_their_dlq() {
        let topic = "t".repeat(domain::MAX_ENTITY_PATH_BYTES);
        let subscription = "s".repeat(domain::MAX_SUBSCRIPTION_NAME_CHARACTERS);
        let address = format!("{topic}/Subscriptions/{subscription}/$DeadLetterQueue");
        let resolved = resolve_entity(&address, Role::Receiver)
            .expect("separately valid maximum components form a valid composite address");
        assert_eq!(
            resolved.as_str(),
            format!("{topic}/subscriptions/{subscription}/$deadletterqueue")
        );
        assert!(resolved.as_str().len() > domain::MAX_ENTITY_PATH_BYTES);
    }

    #[test]
    fn management_addresses_canonicalize_every_identity_segment() {
        assert_eq!(
            management_entity("OrDeRs/$DeadLetterQueue/$MaNaGeMeNt")
                .expect("management suffix")
                .expect("the DLQ management entity resolves")
                .as_str(),
            "orders/$deadletterqueue"
        );
        assert_eq!(
            management_entity("ORDERS/$MANAGEMENT")
                .expect("management suffix")
                .expect("the queue management entity resolves")
                .as_str(),
            "orders"
        );
        assert_eq!(
            management_entity("BiLlInG/Subscriptions/AcCoUnTiNg/$Management")
                .expect("management suffix")
                .expect("the subscription management entity resolves")
                .as_str(),
            "billing/subscriptions/accounting"
        );
        assert_eq!(
            management_entity("Billing/Subscriptions/Accounting/$DeadLetterQueue/$MANAGEMENT")
                .expect("management suffix")
                .expect("the subscription DLQ management entity resolves")
                .as_str(),
            "billing/subscriptions/accounting/$deadletterqueue"
        );
        assert!(management_entity("éxxxxxxxxxxx").is_none());
    }

    #[test]
    fn entity_addresses_come_from_the_authoritative_terminus() {
        assert_eq!(
            address_for_role(&Role::Sender, "generated-source", "orders"),
            "orders"
        );
        assert_eq!(
            address_for_role(&Role::Receiver, "orders", "generated-target"),
            "orders"
        );
    }

    #[test]
    fn a_rejection_reaches_the_wire_as_its_condition() {
        let rejection = BrokerRejection::Refused(domain::BrokerError::QueueNotFound);
        let error = rejection_error(&rejection);
        assert_eq!(
            error.condition,
            ErrorCondition::Custom(Symbol::from(crate::NOT_FOUND))
        );
    }

    #[test]
    fn a_send_accepts_suppression_and_a_batch_requires_one_sequence_per_child() {
        assert!(
            SendOutcome::Single.matches(&CommandOutcome::DuplicateSuppressed {
                sequence: domain::SequenceNumber::new(1)
            })
        );
        assert!(SendOutcome::Batch(2).matches(&CommandOutcome::BatchSent {
            sequences: vec![
                domain::SequenceNumber::new(1),
                domain::SequenceNumber::new(2)
            ],
            stored: 1,
        }));
        assert!(!SendOutcome::Batch(2).matches(&CommandOutcome::BatchSent {
            sequences: vec![domain::SequenceNumber::new(1)],
            stored: 1,
        }));
        assert!(!SendOutcome::Batch(2).matches(&CommandOutcome::BatchSent {
            sequences: vec![
                domain::SequenceNumber::new(1),
                domain::SequenceNumber::new(2)
            ],
            stored: 3,
        }));
        assert!(!SendOutcome::Batch(1).matches(&CommandOutcome::Sent {
            sequence: domain::SequenceNumber::new(1)
        }));
        assert!(SendOutcome::Single.matches(&CommandOutcome::Published {
            sequences: vec![domain::SequenceNumber::new(1)],
            subscriptions: vec![],
        }));
        assert!(!SendOutcome::Single.matches(&CommandOutcome::Published {
            sequences: vec![
                domain::SequenceNumber::new(1),
                domain::SequenceNumber::new(2),
            ],
            subscriptions: vec![],
        }));
        assert!(SendOutcome::Batch(2).matches(&CommandOutcome::Published {
            sequences: vec![
                domain::SequenceNumber::new(1),
                domain::SequenceNumber::new(2),
            ],
            subscriptions: vec![],
        }));
    }
}
