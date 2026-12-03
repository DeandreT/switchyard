//! Ordinary Atom queue definition Get/Create/Update on the installed listener.
mod xml;

use std::future::Future;

use domain::{EntityPath, NamespaceName, QueueConfig, QueueConfigUpdate};
use hyper::{Method, StatusCode};
use roxmltree::Node;

use super::{
    https::{
        Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile,
        Refusal, Reply,
    },
    subscription_get::SubscriptionGet,
    xml::{Error, description, parse_definition},
};
use crate::{
    EntityAddress, EntityBackend, EntityProfile, EntityService, GetEntityRequest, ServiceError,
    rpc::{BackendErrorClassifier, BackendErrorKind},
};

#[derive(Clone, Copy, Debug)]
pub enum QueueWrite {
    Create(QueueConfig),
    Update(QueueConfigUpdate),
}

impl QueueWrite {
    /// True when all selected definition fields can be returned exactly.
    /// The serialized owner checks this on the prospective result before write.
    pub fn supports_reply(config: QueueConfig) -> bool {
        xml::check_profile(config).is_ok()
    }
}

/// Selected mutations must return their actual post-command profile from the
/// same serialized owner turn. An unsupported owner refuses before mutation.
pub trait QueueBackend: EntityBackend {
    fn write_queue(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: QueueWrite,
    ) -> impl Future<Output = Result<QueueConfig, ServiceError<Self::Error>>> + Send;
}

pub struct QueueDefinitions<B, C> {
    namespace: NamespaceName,
    backend: B,
    classifier: C,
    subscription: SubscriptionGet<B, C>,
}

impl<B: QueueBackend, C: BackendErrorClassifier<B::Error> + Clone> QueueDefinitions<B, C> {
    pub fn new(namespace: NamespaceName, backend: B, classifier: C) -> Self {
        let service = EntityService::new(namespace.clone(), backend.clone());
        Self {
            namespace,
            backend,
            subscription: SubscriptionGet::new(service, classifier.clone()),
            classifier,
        }
    }

    pub(super) async fn get(
        &self,
        head: &AuthorizedHead,
        path: &EntityPath,
    ) -> Result<EntityProfile, Refusal> {
        let service = EntityService::new(self.namespace.clone(), self.backend.clone());
        #[cfg(feature = "workload-tls")]
        let service = service.with_connection(head.connection.clone());
        let result = service
            .get(GetEntityRequest {
                namespace: head.namespace().to_string(),
                address: EntityAddress::Entity {
                    path: path.to_string(),
                },
            })
            .await
            .map_err(|error| self.failure(error))?;
        if &result.path != path || result.namespace != self.namespace {
            return Err(Refusal::Internal);
        }
        if result.placement_group_id.is_some()
            || result.max_size_bytes.is_some()
            || result.used_logical_bytes.is_some()
        {
            return Err(Refusal::Unsupported);
        }
        Ok(result.profile)
    }

    pub(super) async fn put(
        &self,
        request: &AuthorizedRequest,
        path: &EntityPath,
        description: Node<'_, '_>,
    ) -> Result<Reply, Refusal> {
        let head = request.head();
        let replace = head.queue_replace();
        let input = xml::Input::parse(description, replace).map_err(|_| Refusal::Invalid)?;
        let write = if replace {
            QueueWrite::Update(input.update())
        } else {
            QueueWrite::Create(input.create().map_err(|_| Refusal::Invalid)?)
        };
        #[cfg(feature = "workload-tls")]
        if head
            .connection
            .as_ref()
            .is_some_and(|connection| connection.ensure_live().is_err())
        {
            return Err(Refusal::Forbidden);
        }
        let config = self
            .backend
            .write_queue(self.namespace.clone(), path.clone(), write)
            .await
            .map_err(|error| self.failure(error))?;
        reply(
            if replace {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            },
            config,
            path,
        )
    }

    pub(super) fn failure(&self, error: ServiceError<B::Error>) -> Refusal {
        use BackendErrorKind as Kind;
        match error {
            #[cfg(feature = "workload-tls")]
            ServiceError::AuthorizationExpired => Refusal::Forbidden,
            ServiceError::ForeignNamespace { .. } => Refusal::Forbidden,
            ServiceError::NotFound { .. } => Refusal::NotFound,
            ServiceError::Unsupported(_) => Refusal::Unsupported,
            ServiceError::Identifier(_)
            | ServiceError::InvalidEntityPath
            | ServiceError::AddressKindMismatch => Refusal::Invalid,
            ServiceError::Backend(error) => match self.classifier.classify(&error) {
                Kind::NotFound => Refusal::NotFound,
                Kind::AlreadyExists => Refusal::AlreadyExists,
                Kind::InvalidArgument | Kind::FailedPrecondition => Refusal::Invalid,
                Kind::Unavailable => Refusal::Retiring,
                _ => Refusal::Internal,
            },
            _ => Refusal::Internal,
        }
    }
}

impl<B: QueueBackend + 'static, C: BackendErrorClassifier<B::Error> + Clone + 'static> Handler
    for QueueDefinitions<B, C>
{
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        if let Address::Entity(path) = head.address() {
            if !super::xml::valid_scalar(path.as_str()) {
                return Err(Refusal::Invalid);
            }
            match (head.method(), head.profile()) {
                (method, Profile::DefinitionSingleton) if method == Method::GET => {
                    return Ok(BodyMode::Empty);
                }
                (method, Profile::DefinitionWrite) if method == Method::PUT => {
                    if head.reply_bytes() < super::xml::XML_BYTES {
                        return Err(Refusal::Unsupported);
                    }
                    return Ok(BodyMode::Bytes);
                }
                _ => {}
            }
        }
        self.subscription.select(head)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            let Address::Entity(path) = head.address() else {
                return self.subscription.handle(request).await;
            };
            match (head.method(), head.profile()) {
                (method, Profile::DefinitionSingleton) if method == Method::GET => {
                    let EntityProfile::Queue(config) = self.get(head, path).await? else {
                        return Err(Refusal::Unsupported);
                    };
                    reply(StatusCode::OK, config, path)
                }
                (method, Profile::DefinitionWrite) if method == Method::PUT => {
                    let doc = parse_definition(request.body()).map_err(|_| Refusal::Invalid)?;
                    let description = description(&doc).map_err(|_| Refusal::Invalid)?;
                    self.put(&request, path, description).await
                }
                _ => Err(Refusal::Unsupported),
            }
        })
    }
}

pub(super) fn reply(
    status: StatusCode,
    config: QueueConfig,
    path: &EntityPath,
) -> Result<Reply, Refusal> {
    let bytes = xml::entry(path, config).map_err(|error| match error {
        Error::Invalid => Refusal::Internal,
        Error::Unsupported => Refusal::Unsupported,
    })?;
    Ok(Reply::definition(status, bytes))
}
