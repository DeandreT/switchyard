//! Quorum-backed [`PolicyBackend`] adapter routing native and Atom namespace
//! policy calls and owner-gated operational entity reads to one [`PrimaryRouter`].

use std::time::Duration;

use admin_api::{
    EntityTarget,
    atom::{
        https::{
            AuthorizedHead, AuthorizedRequest, BodyMode, ConfigurationError, Handler,
            HandlerFuture, Refusal,
        },
        namespace_policy::NamespacePolicyAtomHandler,
    },
    policy_admin::{EntityReadScope, PolicyBackend, PolicyBackendError},
};
use auth::policy_admin::{
    PolicyMutationReceipt, RedactedPolicyView, SealedActor, StewardCommand, VerifyProfile,
};
use cluster::consensus::driver::{
    application::PolicyMutationOutcome,
    primary::{PrimaryError, PrimaryRouter, ReadQuery, ReadValue},
};
use domain::{AdminCatalogEntry, NamespaceName};
use tokio::time::Instant;

use crate::{DEFAULT_REPLICATED_REQUEST_TIMEOUT, RequestControl, with_request_control};

/// Single quorum-backed [`PolicyBackend`] shared by opt-in native gRPC and
/// Atom HTTPS adapters.
///
/// Honors caller-originated [`RequestControl`] deadlines (`grpc-timeout` or
/// Atom request deadlines) without restarting them. Never retries a mutation
/// whose post-admission outcome is [`PrimaryError::Unknown`].
#[derive(Clone)]
pub struct ClusterPolicyBackend {
    router: PrimaryRouter,
    default_timeout: Duration,
}

impl ClusterPolicyBackend {
    pub fn new(router: PrimaryRouter) -> Self {
        Self {
            router,
            default_timeout: DEFAULT_REPLICATED_REQUEST_TIMEOUT,
        }
    }

    pub fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }

    pub fn router(&self) -> &PrimaryRouter {
        &self.router
    }

    fn effective_deadline(&self) -> Result<(RequestControl, Instant), PolicyBackendError> {
        let control = crate::broker::current_request_control();
        if control.is_cancelled() || control.is_expired() {
            return Err(PolicyBackendError::Unavailable);
        }
        let deadline = control.bounded_deadline(self.default_timeout);
        if Instant::now() >= deadline {
            return Err(PolicyBackendError::Unavailable);
        }
        Ok((control, deadline))
    }
}

impl PolicyBackend for ClusterPolicyBackend {
    async fn get_policy(
        &self,
        namespace: NamespaceName,
        actor: SealedActor,
    ) -> Result<RedactedPolicyView, PolicyBackendError> {
        let (control, deadline) = self.effective_deadline()?;
        let read = tokio::select! {
            biased;
            () = control.cancelled() => return Err(PolicyBackendError::Unavailable),
            result = self.router.read_authorized(
                &namespace,
                ReadQuery::NamespacePolicy,
                actor,
                deadline,
            ) => result.map_err(map_primary_error)?,
        };
        match read.value {
            ReadValue::NamespacePolicy(view) => Ok(view),
            _ => Err(PolicyBackendError::Internal),
        }
    }

    async fn mutate_policy(
        &self,
        namespace: NamespaceName,
        actor: SealedActor,
        command: StewardCommand,
    ) -> Result<PolicyMutationReceipt, PolicyBackendError> {
        // Pre-admission cancellation/expiry check only; once handed to the
        // primary router, the mutation future must run to its own deadline so a
        // post-admission ambiguity surfaces cleanly as `Unknown`.
        let (_control, deadline) = self.effective_deadline()?;
        let result = self
            .router
            .mutate_namespace_policy(&namespace, actor, command, deadline)
            .await
            .map_err(map_primary_error)?;
        match result.outcome {
            PolicyMutationOutcome::Applied(receipt) => Ok(receipt),
            PolicyMutationOutcome::Refused(error) => {
                Err(PolicyBackendError::from_policy_admin_error(error))
            }
        }
    }

    async fn get_entity_authorized(
        &self,
        namespace: NamespaceName,
        target: EntityTarget,
        scope: EntityReadScope,
        actor: SealedActor,
    ) -> Result<Option<AdminCatalogEntry>, PolicyBackendError> {
        let (control, deadline) = self.effective_deadline()?;
        let query = match (scope, target) {
            (EntityReadScope::NamespaceRoot, EntityTarget::Entity(path)) => {
                ReadQuery::NativeAdminEntity(path)
            }
            (EntityReadScope::NamespaceRoot, EntityTarget::Subscription { topic, name, .. }) => {
                ReadQuery::NativeAdminSubscription { topic, name }
            }
            (EntityReadScope::CanonicalRoute, EntityTarget::Entity(path)) => {
                ReadQuery::AdminEntity(path)
            }
            (EntityReadScope::CanonicalRoute, EntityTarget::Subscription { topic, name, .. }) => {
                ReadQuery::AdminSubscription { topic, name }
            }
        };
        let read = tokio::select! {
            biased;
            () = control.cancelled() => return Err(PolicyBackendError::Unavailable),
            result = self.router.read_authorized(&namespace, query, actor, deadline) => {
                result.map_err(map_primary_error)?
            }
        };
        match read.value {
            ReadValue::AdminEntry(entry) => Ok(entry),
            _ => Err(PolicyBackendError::Internal),
        }
    }
}

/// Atom handler wrapper binding each request's HTTPS deadline into
/// [`RequestControl`] for downstream quorum routing.
pub struct ScopedPolicyAtomHandler<P>(NamespacePolicyAtomHandler<P>);

impl<P: PolicyBackend> Handler for ScopedPolicyAtomHandler<P> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        self.0.select(head)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        let control = RequestControl::with_deadline(request.head().deadline());
        Box::pin(with_request_control(control, self.0.handle(request)))
    }
}

/// Constructs an isolated opt-in Atom handler backed by `backend` with
/// request-deadline propagation. Never activates replicated Atom in the CLI.
pub fn managed_atom_handler<P: PolicyBackend>(
    namespace: NamespaceName,
    verify_profile: VerifyProfile,
    backend: P,
) -> Result<ScopedPolicyAtomHandler<P>, ConfigurationError> {
    Ok(ScopedPolicyAtomHandler(NamespacePolicyAtomHandler::new(
        namespace,
        verify_profile,
        backend,
    )?))
}

fn map_primary_error(error: PrimaryError) -> PolicyBackendError {
    match error {
        PrimaryError::WrongNamespace => PolicyBackendError::Denied,
        PrimaryError::Unavailable
        | PrimaryError::PlacementMismatch
        | PrimaryError::ClockRegression { .. } => PolicyBackendError::Unavailable,
        PrimaryError::Unknown => PolicyBackendError::Unknown,
        PrimaryError::Policy(error) => PolicyBackendError::from_policy_admin_error(error),
        PrimaryError::InvalidCommand(_)
        | PrimaryError::UnstagedReceiveDelete
        | PrimaryError::InvalidRead => PolicyBackendError::Invalid,
        PrimaryError::Read(_) | PrimaryError::Catalog(_) => PolicyBackendError::Internal,
    }
}
