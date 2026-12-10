//! Server-owned TLS/HTTP/1 boundary. Operations require an installed handler;
//! defaults are closed, including collections, runtime, and rules.
mod listener;
mod route;
pub use listener::{HttpsListener, Retirement};
pub use route::{Address, Profile};

use crate::transport::TaskFamily;
use auth::{
    JwtError, JwtPolicy, Permission, ResourceScope,
    policy_admin::{
        MAX_REPLY_BYTES, MAX_REQUEST_BYTES, PolicyAdminError, SealedActor, VerifyProfile,
    },
};
use bytes::Bytes;
use domain::NamespaceName;
use http_body::Body;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Response, StatusCode, Version, header};
use rustls::{ServerConfig, pki_types::PrivateKeyDer};
use std::{
    convert::Infallible,
    fmt,
    future::Future,
    io::Cursor,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Semaphore, oneshot},
    time::Instant,
};

pub type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<Reply, Refusal>> + Send + 'a>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Unauthenticated,
    Forbidden,
    Invalid,
    NotFound,
    BindingNotFound,
    AlreadyExists,
    PreconditionFailed,
    Conflict,
    Unsupported,
    RuntimeUnavailable,
    Encoding,
    TooLarge,
    Headers,
    BodyTimeout,
    Deadline,
    Busy,
    Retiring,
    Unavailable,
    OutcomeUnknown,
    Internal,
}
impl Refusal {
    pub fn status(self) -> StatusCode {
        match self {
            Self::Unauthenticated => StatusCode::UNAUTHORIZED,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::Invalid | Self::RuntimeUnavailable => StatusCode::BAD_REQUEST,
            Self::NotFound | Self::BindingNotFound => StatusCode::NOT_FOUND,
            Self::AlreadyExists | Self::Conflict => StatusCode::CONFLICT,
            Self::PreconditionFailed => StatusCode::PRECONDITION_FAILED,
            Self::Unsupported => StatusCode::NOT_IMPLEMENTED,
            Self::Encoding => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Headers => StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            Self::BodyTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::Deadline | Self::OutcomeUnknown => StatusCode::GATEWAY_TIMEOUT,
            Self::Busy | Self::Retiring | Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
    fn message(self) -> &'static [u8] {
        match self {
            Self::Unauthenticated => b"valid bearer credential required",
            Self::Forbidden => b"management permission required",
            Self::Invalid => b"unsupported Atom input",
            Self::NotFound => b"entity definition not found",
            Self::BindingNotFound => b"namespace policy binding not found",
            Self::AlreadyExists => b"entity definition already exists",
            Self::PreconditionFailed => b"expected namespace policy revision does not match",
            Self::Conflict => b"namespace policy state conflict",
            Self::Unsupported => b"Atom adapters unavailable",
            Self::RuntimeUnavailable => b"runtime profile unavailable",
            Self::Encoding => b"unsupported body encoding",
            Self::TooLarge => b"request body too large",
            Self::Headers => b"request headers too large",
            Self::BodyTimeout => b"request body deadline expired",
            Self::Deadline => b"request deadline expired; outcome unknown",
            Self::Busy => b"Atom request capacity reached",
            Self::Retiring => b"Atom listener retiring",
            Self::Unavailable => b"namespace policy backend unavailable",
            Self::OutcomeUnknown => crate::rpc::MUTATION_OUTCOME_UNKNOWN.as_bytes(),
            Self::Internal => b"Atom operation failed",
        }
    }
    #[cfg(test)]
    pub(crate) fn message_text(self) -> &'static [u8] {
        self.message()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub header_bytes: usize,
    pub headers: usize,
    pub body_bytes: usize,
    pub reply_bytes: usize,
    pub connections: usize,
    pub requests: usize,
    pub handshake_timeout: Duration,
    pub header_timeout: Duration,
    pub body_timeout: Duration,
    pub request_timeout: Duration,
    pub connection_timeout: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            header_bytes: 16 * 1024,
            headers: 64,
            body_bytes: 256 * 1024,
            reply_bytes: 256 * 1024,
            connections: 128,
            requests: 128,
            handshake_timeout: Duration::from_secs(10),
            header_timeout: Duration::from_secs(10),
            body_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            connection_timeout: Duration::from_secs(60),
        }
    }
}
impl Limits {
    fn validate(self) -> Result<(), ConfigurationError> {
        if !(8192..=65536).contains(&self.header_bytes)
            || !(1..=128).contains(&self.headers)
            || !(1..=1024 * 1024).contains(&self.body_bytes)
            || !(128..=1024 * 1024).contains(&self.reply_bytes)
            || !(1..=1024).contains(&self.connections)
            || !(1..=1024).contains(&self.requests)
            || [
                self.handshake_timeout,
                self.header_timeout,
                self.body_timeout,
                self.request_timeout,
                self.connection_timeout,
            ]
            .iter()
            .any(|duration| duration.is_zero() || *duration > Duration::from_secs(3600))
            || self.request_timeout <= self.body_timeout
            || self.connection_timeout < self.request_timeout
        {
            return Err(ConfigurationError);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConfigurationError;
impl fmt::Display for ConfigurationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid Atom HTTPS configuration")
    }
}
impl std::error::Error for ConfigurationError {}

/// Prepared identity/policy only; never holds an opened durable backend.
pub struct Configuration {
    tls: Option<Arc<ServerConfig>>,
    policy: Option<JwtPolicy>,
    verify_profile: Option<VerifyProfile>,
    #[cfg(feature = "workload-tls")]
    workload: Option<auth::workload::PreparedWorkloadTls>,
    namespace: NamespaceName,
    root: ResourceScope,
    limits: Limits,
}
impl Configuration {
    pub fn new(
        certificate: &[u8],
        key: &[u8],
        policy: JwtPolicy,
        namespace: NamespaceName,
        root: ResourceScope,
    ) -> Result<Self, ConfigurationError> {
        if certificate.len() > 64 * 1024
            || key.len() > 16 * 1024
            || root.path().next().is_some()
            || root.host().split('.').next() != Some(namespace.as_str())
        {
            return Err(ConfigurationError);
        }
        let items = rustls_pemfile::read_all(&mut Cursor::new(certificate))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ConfigurationError)?;
        let mut certs = Vec::new();
        for item in items {
            match item {
                rustls_pemfile::Item::X509Certificate(cert) => certs.push(cert),
                _ => return Err(ConfigurationError),
            }
        }
        if certs.is_empty() || certs.len() > 8 {
            return Err(ConfigurationError);
        }
        let mut keys = rustls_pemfile::read_all(&mut Cursor::new(key))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ConfigurationError)?;
        if keys.len() != 1 {
            return Err(ConfigurationError);
        }
        let key = match keys.pop().unwrap() {
            rustls_pemfile::Item::Pkcs1Key(key) => PrivateKeyDer::Pkcs1(key),
            rustls_pemfile::Item::Pkcs8Key(key) => PrivateKeyDer::Pkcs8(key),
            rustls_pemfile::Item::Sec1Key(key) => PrivateKeyDer::Sec1(key),
            _ => return Err(ConfigurationError),
        };
        let mut tls =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| ConfigurationError)?
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|_| ConfigurationError)?;
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            tls: Some(Arc::new(tls)),
            policy: Some(policy),
            verify_profile: None,
            #[cfg(feature = "workload-tls")]
            workload: None,
            namespace,
            root,
            limits: Limits::default(),
        })
    }

    /// Opt-in managed namespace-policy HTTPS configuration pinned to an immutable
    /// offline `VerifyProfile` over TLS (no workload-certificate bypass).
    pub fn managed_policy(
        certificate: &[u8],
        key: &[u8],
        verify_profile: VerifyProfile,
        namespace: NamespaceName,
    ) -> Result<Self, ConfigurationError> {
        let mut config = Self::new(
            certificate,
            key,
            verify_profile.jwt_policy().clone(),
            namespace,
            verify_profile.namespace_root().clone(),
        )?;
        config.verify_profile = Some(verify_profile);
        Ok(config)
    }

    #[cfg(feature = "workload-tls")]
    pub fn workload(
        endpoint: auth::workload::PreparedWorkloadTls,
        policy: Option<JwtPolicy>,
        namespace: NamespaceName,
        root: ResourceScope,
    ) -> Result<Self, ConfigurationError> {
        if root.path().next().is_some()
            || root.host().split('.').next() != Some(namespace.as_str())
            || endpoint.namespace() != &root
            || (!endpoint.requires_client_certificate() && policy.is_none())
        {
            return Err(ConfigurationError);
        }
        Ok(Self {
            tls: None,
            policy,
            verify_profile: None,
            workload: Some(endpoint),
            namespace,
            root,
            limits: Limits::default(),
        })
    }
    pub fn with_limits(mut self, limits: Limits) -> Result<Self, ConfigurationError> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }
}

/// Credential-free, canonical, authorized metadata. Construction is private.
pub struct AuthorizedHead {
    #[cfg(feature = "workload-tls")]
    pub(super) connection: Option<crate::workload::Connection>,
    actor: Option<SealedActor>,
    namespace: NamespaceName,
    address: Address,
    scope: ResourceScope,
    method: Method,
    profile: Profile,
    queue_replace: bool,
    reply_bytes: usize,
    deadline: Instant,
}
impl AuthorizedHead {
    pub fn sealed_actor(&self) -> Option<&SealedActor> {
        self.actor.as_ref()
    }
    pub fn namespace(&self) -> &NamespaceName {
        &self.namespace
    }
    pub fn address(&self) -> &Address {
        &self.address
    }
    pub fn scope(&self) -> &ResourceScope {
        &self.scope
    }
    pub fn method(&self) -> &Method {
        &self.method
    }
    pub fn profile(&self) -> Profile {
        self.profile
    }
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(super) fn queue_replace(&self) -> bool {
        self.queue_replace
    }
    pub(super) fn reply_bytes(&self) -> usize {
        self.reply_bytes
    }
}
pub struct AuthorizedRequest {
    head: AuthorizedHead,
    body: Vec<u8>,
}
impl AuthorizedRequest {
    pub fn head(&self) -> &AuthorizedHead {
        &self.head
    }
    pub fn body(&self) -> &[u8] {
        &self.body
    }
    #[cfg(test)]
    pub(crate) fn test_namespace_policy_get(
        namespace: NamespaceName,
        root: ResourceScope,
        actor: SealedActor,
    ) -> Self {
        Self {
            head: AuthorizedHead {
                #[cfg(feature = "workload-tls")]
                connection: None,
                actor: Some(actor),
                namespace,
                address: Address::NamespacePolicy,
                scope: root,
                method: Method::GET,
                profile: Profile::NamespacePolicyGet,
                queue_replace: false,
                reply_bytes: Limits::default().reply_bytes,
                deadline: Instant::now() + Duration::from_secs(10),
            },
            body: Vec::new(),
        }
    }
}
#[derive(Clone, Copy)]
pub enum BodyMode {
    Empty,
    Bytes,
}
pub struct Reply {
    status: StatusCode,
    bytes: Vec<u8>,
    media: ReplyMedia,
}
enum ReplyMedia {
    Text,
    Atom,
    Xml,
}
impl Reply {
    pub fn new(status: StatusCode, bytes: Vec<u8>) -> Self {
        Self {
            status,
            bytes,
            media: ReplyMedia::Text,
        }
    }
    pub(super) fn atom_entry(bytes: Vec<u8>) -> Self {
        Self::definition(StatusCode::OK, bytes)
    }
    pub(super) fn definition(status: StatusCode, bytes: Vec<u8>) -> Self {
        Self {
            status,
            bytes,
            media: ReplyMedia::Atom,
        }
    }
    pub(super) fn xml_error(status: StatusCode, bytes: Vec<u8>) -> Self {
        Self {
            status,
            bytes,
            media: ReplyMedia::Xml,
        }
    }
    #[cfg(test)]
    pub(crate) fn status(&self) -> StatusCode {
        self.status
    }
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Trusted extension boundary for future adapters, called ONLY after authorization.
/// Selection does not poll the body. Once handle begins its original is retained
/// through completion/join even if the wire deadline or client connection ends.
pub trait Handler: Send + Sync + 'static {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal>;
    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_>;
}
pub struct ClosedRoutes;
impl Handler for ClosedRoutes {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if head.method != Method::GET {
            return Err(Refusal::Invalid);
        }
        Err(match head.profile {
            Profile::RuntimeUnavailable | Profile::TopicDefinitions { .. } => {
                Refusal::RuntimeUnavailable
            }
            _ => Refusal::Unsupported,
        })
    }
    fn handle(&self, _: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async { Err(Refusal::Unsupported) })
    }
}

struct Admission {
    retired: bool,
    permits: Arc<Semaphore>,
    requests: TaskFamily,
}
#[derive(Clone)]
struct Boundary {
    #[cfg(test)]
    waiting: Arc<tokio::sync::Notify>,
    #[cfg(feature = "workload-tls")]
    connection: Option<crate::workload::Connection>,
    config: Arc<Configuration>,
    handler: Arc<dyn Handler>,
    admission: Arc<Mutex<Admission>>,
}

fn accepts_atom_body(content_type: &str, profile: Profile) -> bool {
    if [
        "application/atom+xml",
        "application/atom+xml; charset=utf-8",
        "application/atom+xml;charset=utf-8",
    ]
    .iter()
    .any(|allowed| content_type.eq_ignore_ascii_case(allowed))
    {
        return true;
    }
    if profile != Profile::RuleCreate {
        return false;
    }

    // RFC 5023 §12.1 distinguishes an Atom entry from a feed. Only the
    // named rule Create profile accepts this explicit declaration; the XML
    // decoder still requires an entry and validates its restricted payload.
    let mut parts = content_type
        .split(';')
        .map(|part| part.trim_matches([' ', '\t']));
    if !parts
        .next()
        .is_some_and(|base| base.eq_ignore_ascii_case("application/atom+xml"))
    {
        return false;
    }
    let mut entry = false;
    let mut charset = false;
    for parameter in parts {
        let Some((name, value)) = parameter.split_once('=') else {
            return false;
        };
        let value = value
            .strip_prefix('"')
            .and_then(|value| value.strip_suffix('"'))
            .unwrap_or(value);
        if name.eq_ignore_ascii_case("type") && value.eq_ignore_ascii_case("entry") && !entry {
            entry = true;
        } else if name.eq_ignore_ascii_case("charset")
            && value.eq_ignore_ascii_case("utf-8")
            && !charset
        {
            charset = true;
        } else {
            return false;
        }
    }
    entry
}

impl Boundary {
    fn ensure_live(&self) -> Result<(), Refusal> {
        #[cfg(feature = "workload-tls")]
        if self
            .connection
            .as_ref()
            .is_some_and(|connection| connection.ensure_live().is_err())
        {
            return Err(Refusal::Unauthenticated);
        }
        Ok(())
    }
    fn authorize(
        &self,
        parts: &hyper::http::request::Parts,
        deadline: Instant,
    ) -> Result<AuthorizedHead, Refusal> {
        if parts.version != Version::HTTP_11 {
            return Err(Refusal::Invalid);
        }
        let address = route::address(&parts.uri)?;
        let scope = address.scope(&self.config.root)?;
        self.ensure_live()?;
        let mut auth = parts.headers.get_all(header::AUTHORIZATION).iter();
        let actor =
            if let Some(value) = auth.next() {
                let value = value.to_str().map_err(|_| Refusal::Unauthenticated)?;
                if auth.next().is_some() {
                    return Err(Refusal::Unauthenticated);
                }
                let (scheme, token) = value.split_once(' ').ok_or(Refusal::Unauthenticated)?;
                if !scheme.eq_ignore_ascii_case("bearer")
                    || token.is_empty()
                    || token.bytes().any(|byte| byte.is_ascii_whitespace())
                {
                    return Err(Refusal::Unauthenticated);
                }
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| Refusal::Internal)?
                    .as_secs();
                let grant = self
                    .config
                    .policy
                    .as_ref()
                    .ok_or(Refusal::Unauthenticated)?
                    .validate(token, &scope, now)
                    .map_err(|error| {
                        if error == JwtError::ScopeMismatch {
                            Refusal::Forbidden
                        } else {
                            Refusal::Unauthenticated
                        }
                    })?;
                if !grant.allows(&scope, Permission::Manage, now) {
                    return Err(Refusal::Forbidden);
                }
                if let Some(verify_profile) = self.config.verify_profile.as_ref() {
                    Some(verify_profile.seal_verified_grant(&grant).map_err(
                        |error| match error {
                            PolicyAdminError::Unauthenticated
                            | PolicyAdminError::CredentialExpired => Refusal::Unauthenticated,
                            _ => Refusal::Forbidden,
                        },
                    )?)
                } else {
                    None
                }
            } else {
                if self.config.verify_profile.is_some() {
                    return Err(Refusal::Unauthenticated);
                }
                #[cfg(feature = "workload-tls")]
                {
                    self.connection
                        .as_ref()
                        .ok_or(Refusal::Unauthenticated)?
                        .authorize(&scope)
                        .map_err(|error| {
                            if error == auth::workload::WorkloadError::IdentityDenied {
                                Refusal::Unauthenticated
                            } else {
                                Refusal::Forbidden
                            }
                        })?;
                }
                #[cfg(not(feature = "workload-tls"))]
                return Err(Refusal::Unauthenticated);
                #[cfg(feature = "workload-tls")]
                None
            };
        if self.config.verify_profile.is_some()
            && crate::policy_admin::SUPPLEMENTARY_AUTH_HEADERS
                .iter()
                .any(|name| parts.headers.contains_key(*name))
        {
            return Err(Refusal::Invalid);
        }
        // Profile decisions (and every trusted handler callback) follow auth.
        let mut profile = route::profile(&parts.uri, &address, &parts.method)?;
        if profile == Profile::RuleCreate && parts.headers.contains_key(header::IF_MATCH) {
            let mut condition = parts.headers.get_all(header::IF_MATCH).iter();
            match (condition.next(), condition.next()) {
                (Some(value), None) if value.as_bytes() == b"*" => profile = Profile::RuleUpdate,
                _ => return Err(Refusal::Invalid),
            }
        }
        if matches!(
            profile,
            Profile::DefinitionDelete
                | Profile::RuleCreate
                | Profile::RuleUpdate
                | Profile::RuleDelete
                | Profile::NamespacePolicyGet
                | Profile::NamespacePolicyMutate
        ) && [
            "if-match",
            "if-none-match",
            "if-modified-since",
            "if-unmodified-since",
            "servicebussupplementaryauthorization",
            "servicebusdlqsupplementaryauthorization",
            "servicebus-supplementaryauthorization",
            "servicebus-dlq-supplementaryauthorization",
        ]
        .into_iter()
        .any(|name| {
            (profile != Profile::RuleUpdate || name != "if-match")
                && parts.headers.contains_key(name)
        }) {
            return Err(Refusal::Invalid);
        }
        let queue_replace = if profile == Profile::DefinitionWrite {
            if [
                "if-none-match",
                "if-unmodified-since",
                "servicebussupplementaryauthorization",
                "servicebusdlqsupplementaryauthorization",
                "servicebus-supplementaryauthorization",
                "servicebus-dlq-supplementaryauthorization",
            ]
            .into_iter()
            .any(|name| parts.headers.contains_key(name))
            {
                return Err(Refusal::Invalid);
            }
            let mut condition = parts.headers.get_all(header::IF_MATCH).iter();
            match (condition.next(), condition.next()) {
                (None, _) => false,
                (Some(value), None) if value.as_bytes() == b"*" => true,
                _ => return Err(Refusal::Invalid),
            }
        } else {
            false
        };
        Ok(AuthorizedHead {
            #[cfg(feature = "workload-tls")]
            connection: self.connection.clone(),
            actor,
            namespace: self.config.namespace.clone(),
            address,
            scope,
            method: parts.method.clone(),
            profile,
            queue_replace,
            reply_bytes: self.config.limits.reply_bytes,
            deadline,
        })
    }

    async fn dispatch<B>(&self, request: Request<B>, deadline: Instant) -> Result<Reply, Refusal>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Send,
    {
        if Instant::now() >= deadline {
            return Err(Refusal::Deadline);
        }
        let (parts, mut body) = request.into_parts();
        let head = self.authorize(&parts, deadline)?;
        let limits = self.config.limits;
        let header_bytes: usize = parts
            .headers
            .iter()
            .map(|(name, value)| name.as_str().len() + value.len() + 4)
            .sum();
        if parts.headers.len() > limits.headers || header_bytes > limits.header_bytes {
            return Err(Refusal::Headers);
        }
        if parts.headers.get_all(header::HOST).iter().count() != 1
            || parts.headers.contains_key(header::UPGRADE)
            || parts.headers.contains_key(header::EXPECT)
        {
            return Err(Refusal::Invalid);
        }
        if [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::TRANSFER_ENCODING,
        ]
        .iter()
        .any(|name| parts.headers.get_all(name).iter().count() > 1)
            || (parts.headers.contains_key(header::CONTENT_LENGTH)
                && parts.headers.contains_key(header::TRANSFER_ENCODING))
        {
            return Err(Refusal::Invalid);
        }
        if parts.headers.contains_key(header::CONTENT_ENCODING) {
            return Err(Refusal::Encoding);
        }
        if Instant::now() >= deadline {
            return Err(Refusal::Deadline);
        }
        let mode = self.handler.select(&head)?;
        let body_limit = if head.profile == Profile::NamespacePolicyMutate {
            limits.body_bytes.min(MAX_REQUEST_BYTES)
        } else {
            limits.body_bytes
        };
        let reply_limit = match head.profile {
            Profile::NamespacePolicyGet => limits
                .reply_bytes
                .min(crate::atom::namespace_policy::MAX_ATOM_POLICY_REPLY_BYTES),
            Profile::NamespacePolicyMutate => limits.reply_bytes.min(MAX_REPLY_BYTES),
            _ => limits.reply_bytes,
        };
        let content_length = match parts.headers.get(header::CONTENT_LENGTH) {
            Some(value) => Some(
                value
                    .to_str()
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .ok_or(Refusal::Invalid)?,
            ),
            None => None,
        };
        if content_length.is_some_and(|length| length > body_limit as u64) {
            return Err(Refusal::TooLarge);
        }
        let transfer = parts.headers.get(header::TRANSFER_ENCODING);
        if transfer.is_some_and(|value| value.as_bytes() != b"chunked") {
            return Err(Refusal::Encoding);
        }
        if matches!(mode, BodyMode::Empty)
            && (content_length.unwrap_or(0) != 0 || transfer.is_some())
        {
            return Err(Refusal::Encoding);
        }
        if matches!(mode, BodyMode::Bytes) {
            let content_type = parts
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .ok_or(Refusal::Encoding)?;
            if !accepts_atom_body(content_type, head.profile) {
                return Err(Refusal::Encoding);
            }
        }
        let body_deadline = deadline.min(Instant::now() + limits.body_timeout);
        if Instant::now() >= body_deadline {
            return Err(Refusal::BodyTimeout);
        }
        let bytes = tokio::time::timeout_at(body_deadline, async {
            let mut bytes = Vec::new();
            if matches!(mode, BodyMode::Bytes) {
                while let Some(frame) = body.frame().await {
                    if Instant::now() >= body_deadline {
                        return Err(Refusal::BodyTimeout);
                    }
                    let frame = frame.map_err(|_| Refusal::Invalid)?;
                    let data = frame.into_data().map_err(|_| Refusal::Encoding)?;
                    if data.len() > body_limit.saturating_sub(bytes.len()) {
                        return Err(Refusal::TooLarge);
                    }
                    bytes.extend_from_slice(&data);
                }
                std::str::from_utf8(&bytes).map_err(|_| Refusal::Encoding)?;
            }
            Ok(bytes)
        })
        .await
        .map_err(|_| Refusal::BodyTimeout)??;
        // A scheduling delay cannot start a fresh mutation after expiry. Once
        // handle begins, however, its original must run through actual completion.
        if Instant::now() >= deadline {
            return Err(Refusal::Deadline);
        }
        self.ensure_live()?;
        let reply = self
            .handler
            .handle(AuthorizedRequest { head, body: bytes })
            .await?;
        if reply.bytes.len() > reply_limit {
            return Err(Refusal::Internal);
        }
        Ok(reply)
    }

    async fn serve(
        &self,
        request: Request<hyper::body::Incoming>,
        deadline: Instant,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        #[cfg(test)]
        self.waiting.notify_one();
        let (send, receive) = oneshot::channel();
        {
            let admission = self.admission.lock().expect("Atom admission");
            if admission.retired {
                return Ok(response(Err(Refusal::Retiring)));
            }
            if let Err(error) = self.ensure_live() {
                return Ok(response(Err(error)));
            }
            let permit = match admission.permits.clone().try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => return Ok(response(Err(Refusal::Busy))),
            };
            let boundary = self.clone();
            admission.requests.spawn_retained(
                async move {
                    let result = boundary.dispatch(request, deadline).await;
                    let _ = send.send(result);
                },
                Some(permit),
            );
        }
        let result = match tokio::time::timeout_at(deadline, receive).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Refusal::Internal),
            Err(_) => Err(Refusal::Deadline),
        };
        Ok(response(if Instant::now() >= deadline {
            Err(Refusal::Deadline)
        } else {
            result
        }))
    }
}

fn response(result: Result<Reply, Refusal>) -> Response<Full<Bytes>> {
    let (status, bytes, media) = match result {
        Ok(reply) => (reply.status, Bytes::from(reply.bytes), reply.media),
        Err(error) => (
            error.status(),
            Bytes::from_static(error.message()),
            ReplyMedia::Text,
        ),
    };
    let mut response = Response::new(Full::new(bytes.clone()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(match media {
            ReplyMedia::Text => "text/plain; charset=utf-8",
            ReplyMedia::Atom => "application/atom+xml; charset=utf-8",
            ReplyMedia::Xml => "application/xml; charset=utf-8",
        }),
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        header::HeaderValue::from(bytes.len()),
    );
    if status == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static("Bearer"),
        );
    }
    response
}

#[cfg(test)]
mod tests;
#[cfg(all(test, feature = "workload-tls"))]
mod workload_tests;
