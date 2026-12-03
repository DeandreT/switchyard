//! Definition-only projection for an explicitly selected finite owner.

use super::*;
use crate::{
    EntityAddress, EntityBackend, EntityDefinition, EntityService, GetEntityRequest,
    ListEntitiesRequest,
};

#[derive(Clone, Copy, Debug)]
pub struct FiniteTopicWrite {
    pub write: TopicWrite,
    pub max_size_bytes: u64,
}

impl FiniteTopicWrite {
    pub fn supports_reply(config: TopicConfig, max_size_bytes: u64) -> bool {
        xml::valid_finite_limit(max_size_bytes) && TopicWrite::supports_reply(config)
    }
}

pub trait FiniteTopicBackend: EntityBackend {
    fn write_finite_topic(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: FiniteTopicWrite,
    ) -> impl Future<Output = Result<TopicConfig, ServiceError<Self::Error>>> + Send;
}

/// Install this handler only on the selected finite owner's listener.
/// DELETE, non-finite definitions, and runtime metrics are not routed here.
pub struct FiniteTopicDefinitions<B, C> {
    namespace: NamespaceName,
    backend: B,
    classifier: C,
}

impl<B: FiniteTopicBackend, C: BackendErrorClassifier<B::Error>> FiniteTopicDefinitions<B, C> {
    pub fn new(namespace: NamespaceName, backend: B, classifier: C) -> Self {
        Self {
            namespace,
            backend,
            classifier,
        }
    }

    fn failure(&self, error: ServiceError<B::Error>) -> Refusal {
        use crate::rpc::BackendErrorKind as Kind;
        match error {
            #[cfg(feature = "workload-tls")]
            ServiceError::AuthorizationExpired => Refusal::Forbidden,
            ServiceError::ForeignNamespace { .. } => Refusal::Forbidden,
            ServiceError::NotFound { .. } => Refusal::NotFound,
            ServiceError::Unsupported(_) => Refusal::Unsupported,
            ServiceError::Backend(error) => match self.classifier.classify(&error) {
                Kind::AlreadyExists => Refusal::AlreadyExists,
                Kind::NotFound => Refusal::NotFound,
                Kind::InvalidArgument | Kind::FailedPrecondition => Refusal::Invalid,
                Kind::Unavailable => Refusal::Retiring,
                Kind::MutationOutcomeUnknown => Refusal::Internal,
                _ => Refusal::Internal,
            },
            _ => Refusal::Internal,
        }
    }

    fn service(&self, _head: &AuthorizedHead) -> EntityService<B> {
        let service = EntityService::new(self.namespace.clone(), self.backend.clone());
        #[cfg(feature = "workload-tls")]
        let service = service.with_connection(_head.connection.clone());
        service
    }

    async fn put(&self, request: &AuthorizedRequest, path: &EntityPath) -> Result<Reply, Refusal> {
        let doc = parse_definition(request.body()).map_err(|_| Refusal::Invalid)?;
        let description = description(&doc).map_err(|_| Refusal::Invalid)?;
        let head = request.head();
        let replace = head.queue_replace();
        let (write, max_size_bytes) =
            xml::finite_write(description, replace).map_err(|_| Refusal::Invalid)?;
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
            .write_finite_topic(
                self.namespace.clone(),
                path.clone(),
                FiniteTopicWrite {
                    write,
                    max_size_bytes,
                },
            )
            .await
            .map_err(|error| self.failure(error))?;
        let bytes = xml::finite_entry(path, config, max_size_bytes).map_err(reply_error)?;
        Ok(Reply::definition(
            if replace {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            },
            bytes,
        ))
    }
}

impl<B: FiniteTopicBackend + 'static, C: BackendErrorClassifier<B::Error> + 'static> Handler
    for FiniteTopicDefinitions<B, C>
{
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        match (head.method(), head.address(), head.profile()) {
            (&Method::GET, Address::Topics, Profile::TopicDefinitions { .. }) => {
                Ok(BodyMode::Empty)
            }
            (&Method::GET, Address::Entity(path), Profile::DefinitionSingleton)
                if sdk_topic_name(path) =>
            {
                Ok(BodyMode::Empty)
            }
            (&Method::PUT, Address::Entity(path), Profile::DefinitionWrite)
                if sdk_topic_name(path) && head.reply_bytes() >= crate::atom::xml::XML_BYTES =>
            {
                Ok(BodyMode::Bytes)
            }
            (_, _, Profile::RuntimeUnavailable) => Err(Refusal::RuntimeUnavailable),
            _ => Err(Refusal::Unsupported),
        }
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            let bytes = match (head.method(), head.address(), head.profile()) {
                (&Method::PUT, Address::Entity(path), Profile::DefinitionWrite) => {
                    return self.put(&request, path).await;
                }
                (&Method::GET, Address::Entity(path), Profile::DefinitionSingleton) => {
                    let definition = self
                        .service(head)
                        .get(GetEntityRequest {
                            namespace: self.namespace.to_string(),
                            address: EntityAddress::Entity {
                                path: path.to_string(),
                            },
                        })
                        .await
                        .map_err(|error| self.failure(error))?;
                    if &definition.path != path || definition.namespace != self.namespace {
                        return Err(Refusal::Internal);
                    }
                    let (config, limit) = project(&definition)?;
                    xml::finite_entry(&definition.path, config, limit)
                }
                (&Method::GET, Address::Topics, Profile::TopicDefinitions { skip }) => {
                    let page = self
                        .service(head)
                        .list(ListEntitiesRequest {
                            namespace: self.namespace.to_string(),
                            kind: domain::AdminCatalogKind::Topics,
                            limit: 2,
                            continuation: None,
                        })
                        .await
                        .map_err(|error| self.failure(error))?;
                    if page.entities.len() > 1 || page.continuation.is_some() {
                        return Err(Refusal::Unsupported);
                    }
                    let entry = page
                        .entities
                        .first()
                        .map(|definition| {
                            if definition.namespace != self.namespace {
                                return Err(Refusal::Internal);
                            }
                            let (config, limit) = project(definition)?;
                            Ok::<_, Refusal>((&definition.path, config, limit))
                        })
                        .transpose()?;
                    xml::finite_feed(if skip == 0 { entry } else { None })
                }
                _ => return Err(Refusal::Unsupported),
            }
            .map_err(reply_error)?;
            Ok(Reply::definition(StatusCode::OK, bytes))
        })
    }
}

fn project(definition: &EntityDefinition) -> Result<(TopicConfig, u64), Refusal> {
    match (
        &definition.profile,
        definition.max_size_bytes,
        definition.used_logical_bytes,
    ) {
        (EntityProfile::Topic(config), Some(limit), Some(usage))
            if usage <= limit
                && definition.placement_group_id.is_none()
                && sdk_topic_name(&definition.path)
                && FiniteTopicWrite::supports_reply(*config, limit) =>
        {
            Ok((*config, limit))
        }
        _ => Err(Refusal::Unsupported),
    }
}

fn reply_error(error: Error) -> Refusal {
    match error {
        Error::Invalid => Refusal::Internal,
        Error::Unsupported => Refusal::Unsupported,
    }
}
