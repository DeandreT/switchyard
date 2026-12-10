//! Library-only authenticated native entity handlers. No listener is started here.

mod conversion;
mod namespace_policy;
mod native_rules;

pub use namespace_policy::{MAX_NATIVE_POLICY_REPLY_BYTES, ManagedEntityRpc, NamespacePolicyRpc};

use std::time::{SystemTime, UNIX_EPOCH};

use auth::{JwtError, JwtPolicy, Permission, ResourceScope};
use domain::AdminCatalogError;
use tonic::{Request, Response, Status, metadata::MetadataMap};

use crate::{
    EntityBackend, EntityGeneration, EntityRetirementOutcome, EntityService, ServiceError, wire,
};

/// Native `Internal` message for a mutation whose outcome is unknown.
pub const MUTATION_OUTCOME_UNKNOWN: &str =
    "mutation may have committed or applied; do not automatically resubmit";
/// Native `Internal` message for a retirement whose outcome is unknown.
pub const RETIREMENT_OUTCOME_UNKNOWN: &str =
    "retirement may have committed; do not automatically resubmit";

/// A deliberately small, public-safe classification, never a backend's message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendErrorKind {
    InvalidArgument,
    NotFound,
    AlreadyExists,
    FailedPrecondition,
    Unavailable,
    MutationOutcomeUnknown,
    Internal,
}

/// Implement in the backend's crate (or inject a closure) to avoid a dependency
/// from this library back to the server. Unclassified errors should be Internal.
pub trait BackendErrorClassifier<E>: Send + Sync {
    fn classify(&self, error: &E) -> BackendErrorKind;
}

impl<E, F> BackendErrorClassifier<E> for F
where
    F: Fn(&E) -> BackendErrorKind + Send + Sync,
{
    fn classify(&self, error: &E) -> BackendErrorKind {
        self(error)
    }
}

/// Secure default when a backend-specific classification has not been supplied.
#[derive(Clone, Copy, Debug, Default)]
pub struct InternalBackendErrors;

impl<E> BackendErrorClassifier<E> for InternalBackendErrors {
    fn classify(&self, _: &E) -> BackendErrorKind {
        BackendErrorKind::Internal
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NamespaceRootRequired;

impl std::fmt::Display for NamespaceRootRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("native administration requires a namespace-root resource scope")
    }
}

impl std::error::Error for NamespaceRootRequired {}

/// Calls require namespace-root Manage from a freshly verified JWT or the
/// explicitly installed actual workload connection. The AMQPS resource host is
/// independent of endpoint DNS and JWT audience. Token decisions are not cached.
#[derive(Clone)]
pub struct EntityRpc<B, C = InternalBackendErrors> {
    service: EntityService<B>,
    policy: Option<JwtPolicy>,
    #[cfg(feature = "workload-tls")]
    connection: Option<crate::workload::Connection>,
    namespace_root: ResourceScope,
    classifier: C,
    #[cfg(test)]
    clock: Option<std::sync::Arc<dyn Fn() -> u64 + Send + Sync>>,
}

impl<B: EntityBackend, C: BackendErrorClassifier<B::Error>> EntityRpc<B, C> {
    pub fn new(
        service: EntityService<B>,
        policy: JwtPolicy,
        namespace_root: ResourceScope,
        classifier: C,
    ) -> Result<Self, NamespaceRootRequired> {
        if namespace_root.path().next().is_some() {
            return Err(NamespaceRootRequired);
        }
        Ok(Self {
            service,
            policy: Some(policy),
            #[cfg(feature = "workload-tls")]
            connection: None,
            namespace_root,
            classifier,
            #[cfg(test)]
            clock: None,
        })
    }

    /// Installs the context derived from this connection's actual TLS admission.
    /// No fabricated JWT policy is needed for certificate-only operation.
    #[cfg(feature = "workload-tls")]
    pub fn with_workload_connection(
        service: EntityService<B>,
        policy: Option<JwtPolicy>,
        namespace_root: ResourceScope,
        classifier: C,
        connection: crate::workload::Connection,
    ) -> Result<Self, NamespaceRootRequired> {
        if namespace_root.path().next().is_some() {
            return Err(NamespaceRootRequired);
        }
        Ok(Self {
            service: service.with_connection(Some(connection.clone())),
            policy,
            namespace_root,
            classifier,
            connection: Some(connection),
            #[cfg(test)]
            clock: None,
        })
    }

    /// Returns only the entity service. Other generated services have no handler
    /// implementations or registration in this library.
    pub fn into_service(self) -> wire::entity_service_server::EntityServiceServer<Self>
    where
        B: 'static,
        C: 'static,
    {
        wire::entity_service_server::EntityServiceServer::new(self)
    }

    /// Check namespace-root Manage before admitting body decoding on a transport.
    pub fn authorize(&self, metadata: &MetadataMap) -> Result<(), Status> {
        #[cfg(feature = "workload-tls")]
        if self
            .connection
            .as_ref()
            .is_some_and(|connection| connection.ensure_live().is_err())
        {
            return Err(unauthenticated());
        }
        let mut values = metadata.get_all("authorization").iter();
        let value = match values.next() {
            Some(value) => value,
            None => {
                #[cfg(feature = "workload-tls")]
                if let Some(connection) = &self.connection {
                    return connection.authorize(&self.namespace_root).map_err(|error| {
                        if error == auth::workload::WorkloadError::IdentityDenied {
                            unauthenticated()
                        } else {
                            denied()
                        }
                    });
                }
                return Err(unauthenticated());
            }
        };
        if values.next().is_some() {
            return Err(unauthenticated());
        }
        let value = value.to_str().map_err(|_| unauthenticated())?;
        let (scheme, token) = value.split_once(' ').ok_or_else(unauthenticated)?;
        if !scheme.eq_ignore_ascii_case("bearer")
            || token.is_empty()
            || token.bytes().any(|byte| byte.is_ascii_whitespace())
        {
            return Err(unauthenticated());
        }
        let now = self.now()?;
        let grant = self
            .policy
            .as_ref()
            .ok_or_else(unauthenticated)?
            .validate(token, &self.namespace_root, now)
            .map_err(|error| match error {
                JwtError::ScopeMismatch => denied(),
                _ => unauthenticated(),
            })?;
        if !grant.allows(&self.namespace_root, Permission::Manage, now) {
            return Err(denied());
        }
        Ok(())
    }

    fn now(&self) -> Result<u64, Status> {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return Ok(clock());
        }
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .map_err(|_| Status::unavailable("authorization clock unavailable"))
    }

    fn status(&self, error: ServiceError<B::Error>) -> Status {
        match error {
            #[cfg(feature = "workload-tls")]
            ServiceError::AuthorizationExpired => unauthenticated(),
            ServiceError::Identifier(_)
            | ServiceError::InvalidEntityPath
            | ServiceError::AddressKindMismatch => invalid(),
            ServiceError::ForeignNamespace { .. } => denied(),
            ServiceError::Unsupported(_) => Status::unimplemented("entity setting unsupported"),
            ServiceError::NotFound { .. } => Status::not_found("entity not found"),
            ServiceError::Catalog(error) => match error {
                AdminCatalogError::InvalidPageSize { .. }
                | AdminCatalogError::InvalidEntityPath
                | AdminCatalogError::InvalidCursor
                | AdminCatalogError::CursorScopeMismatch => invalid(),
                AdminCatalogError::CorruptCatalog | AdminCatalogError::Storage(_) => internal(),
            },
            ServiceError::UnexpectedOutcome { .. } => internal(),
            ServiceError::Backend(error) => match self.classifier.classify(&error) {
                BackendErrorKind::InvalidArgument => invalid(),
                BackendErrorKind::NotFound => Status::not_found("entity not found"),
                BackendErrorKind::AlreadyExists => Status::already_exists("entity already exists"),
                BackendErrorKind::FailedPrecondition => {
                    Status::failed_precondition("entity operation refused")
                }
                BackendErrorKind::Unavailable => Status::unavailable("entity backend unavailable"),
                BackendErrorKind::MutationOutcomeUnknown => {
                    Status::internal(MUTATION_OUTCOME_UNKNOWN)
                }
                BackendErrorKind::Internal => internal(),
            },
        }
    }
}

fn unauthenticated() -> Status {
    Status::unauthenticated("valid bearer credential required")
}

fn denied() -> Status {
    Status::permission_denied("namespace management permission required")
}

fn invalid() -> Status {
    Status::invalid_argument("invalid entity request")
}

fn internal() -> Status {
    Status::internal("entity operation failed")
}

#[tonic::async_trait]
impl<B, C> wire::entity_service_server::EntityService for EntityRpc<B, C>
where
    B: EntityBackend + 'static,
    C: BackendErrorClassifier<B::Error> + 'static,
{
    async fn create_entity(
        &self,
        request: Request<wire::CreateEntityRequest>,
    ) -> Result<Response<wire::Entity>, Status> {
        self.authorize(request.metadata())?;
        let request = request.into_inner().try_into()?;
        let entity = self
            .service
            .create(request)
            .await
            .map_err(|e| self.status(e))?;
        Ok(Response::new(entity.try_into()?))
    }

    async fn get_entity(
        &self,
        request: Request<wire::GetEntityRequest>,
    ) -> Result<Response<wire::Entity>, Status> {
        self.authorize(request.metadata())?;
        let request = request.into_inner().try_into()?;
        let entity = self
            .service
            .get(request)
            .await
            .map_err(|e| self.status(e))?;
        Ok(Response::new(entity.try_into()?))
    }

    async fn list_entities(
        &self,
        request: Request<wire::ListEntitiesRequest>,
    ) -> Result<Response<wire::ListEntitiesResponse>, Status> {
        self.authorize(request.metadata())?;
        let request = request.into_inner().try_into()?;
        let page = self
            .service
            .list(request)
            .await
            .map_err(|e| self.status(e))?;
        Ok(Response::new(page.try_into()?))
    }

    async fn update_entity(
        &self,
        request: Request<wire::UpdateEntityRequest>,
    ) -> Result<Response<wire::Operation>, Status> {
        self.authorize(request.metadata())?;
        if !self.service.supports_lifecycle() {
            return Err(Status::unimplemented("entity update unsupported"));
        }
        let (request, options) = conversion::update(request.into_inner())?;
        self.service
            .update(request, options)
            .await
            .map_err(|e| self.status(e))?;
        Ok(Response::new(operation("updated")))
    }

    async fn delete_entity(
        &self,
        request: Request<wire::DeleteEntityRequest>,
    ) -> Result<Response<wire::Operation>, Status> {
        self.authorize(request.metadata())?;
        if !self.service.supports_lifecycle() {
            return Err(Status::unimplemented("entity deletion unsupported"));
        }
        let request = request.into_inner();
        let generation = request
            .expected_generation
            .filter(|generation| *generation != 0)
            .ok_or_else(invalid)?;
        let listener_epoch = request
            .listener_epoch
            .as_slice()
            .try_into()
            .map_err(|_| invalid())?;
        match self
            .service
            .delete(
                request.try_into()?,
                EntityGeneration {
                    generation,
                    listener_epoch,
                },
            )
            .await
            .map_err(|e| self.status(e))?
        {
            // A successful reply proves the hide, not eventual cleanup completion.
            EntityRetirementOutcome::Hidden => Ok(Response::new(operation("hidden"))),
            EntityRetirementOutcome::StaleGeneration => Err(Status::failed_precondition(
                "entity generation or listener lifetime no longer matches",
            )),
            EntityRetirementOutcome::WaitingForSubscription => Err(Status::failed_precondition(
                "a subscription retirement is still in progress",
            )),
            EntityRetirementOutcome::Unknown => Err(Status::internal(RETIREMENT_OUTCOME_UNKNOWN)),
        }
    }

    async fn get_entity_generation(
        &self,
        request: Request<wire::GetEntityGenerationRequest>,
    ) -> Result<Response<wire::EntityGeneration>, Status> {
        self.authorize(request.metadata())?;
        if !self.service.supports_lifecycle() {
            return Err(Status::unimplemented("entity generation unavailable"));
        }
        let current = self
            .service
            .generation(request.into_inner().try_into()?)
            .await
            .map_err(|error| self.status(error))?;
        Ok(Response::new(wire::EntityGeneration {
            generation: current.generation,
            listener_epoch: current.listener_epoch.to_vec(),
        }))
    }
}

fn operation(state: &str) -> wire::Operation {
    wire::Operation {
        state: state.into(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
