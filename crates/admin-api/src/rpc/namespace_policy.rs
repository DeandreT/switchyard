//! Opt-in authenticated native gRPC adapters for namespace-root RBAC policy
//! administration (`NamespacePolicyService`) and owner-gated `EntityService::GetEntity`.
//!
//! All requests authenticate freshly against the immutable offline `VerifyProfile`
//! (no cached decisions, no request-body identity override, no legacy fallback)
//! and forward opaque `SealedActor` evidence to one quorum-backed [`PolicyBackend`].

use std::time::{SystemTime, UNIX_EPOCH};

use auth::{
    JwtError, Permission, ResourceScope,
    policy_admin::{
        BindingId, CanonicalGrant, MAX_REPLY_BYTES, MAX_REQUEST_BYTES, OperationalRole,
        PolicyAdminError, PolicyMutationReceipt, PolicyRevision, RedactedPolicyView, SealedActor,
        StewardCommand, VerifyProfile,
    },
};
use domain::NamespaceName;
use prost::Message;
use tonic::{Request, Response, Status, metadata::MetadataMap};

use super::{MUTATION_OUTCOME_UNKNOWN, NamespaceRootRequired, denied, invalid, unauthenticated};
use crate::{
    GetEntityRequest,
    policy_admin::{
        EntityReadScope, PolicyBackend, PolicyBackendError, PolicyConflictKind,
        SUPPLEMENTARY_AUTH_HEADERS, check_bound_namespace, parse_canonical_grants, parse_principal,
    },
    wire,
};

/// Bounded protobuf reply budget for native `NamespacePolicyService::GetPolicy`.
///
/// Mirrors the canonical 64 KiB `RedactedPolicyView` ceiling (`MAX_REPLY_BYTES`)
/// plus a 4 KiB protobuf field-tag and length-prefix framing margin so every
/// valid committed policy stays readable over native gRPC while incoming request
/// decoding remains capped at `MAX_REQUEST_BYTES` (64 KiB).
pub const MAX_NATIVE_POLICY_REPLY_BYTES: usize = MAX_REPLY_BYTES + 4 * 1024;

/// Opt-in native `NamespacePolicyService` bound to one immutable namespace and
/// offline JWT verification profile.
#[derive(Clone)]
pub struct NamespacePolicyRpc<P> {
    namespace: NamespaceName,
    verify_profile: VerifyProfile,
    backend: P,
    #[cfg(test)]
    clock: Option<std::sync::Arc<dyn Fn() -> u64 + Send + Sync>>,
}

impl<P: PolicyBackend> NamespacePolicyRpc<P> {
    pub fn new(
        namespace: NamespaceName,
        verify_profile: VerifyProfile,
        backend: P,
    ) -> Result<Self, NamespaceRootRequired> {
        let root = verify_profile.namespace_root();
        if root.path().next().is_some() || root.host().split('.').next() != Some(namespace.as_str())
        {
            return Err(NamespaceRootRequired);
        }
        Ok(Self {
            namespace,
            verify_profile,
            backend,
            #[cfg(test)]
            clock: None,
        })
    }

    pub fn namespace(&self) -> &NamespaceName {
        &self.namespace
    }

    pub fn verify_profile(&self) -> &VerifyProfile {
        &self.verify_profile
    }

    /// Returns the bounded `NamespacePolicyServiceServer` (64 KiB request cap,
    /// `MAX_NATIVE_POLICY_REPLY_BYTES` reply cap).
    pub fn into_service(
        self,
    ) -> wire::namespace_policy_service_server::NamespacePolicyServiceServer<Self> {
        wire::namespace_policy_service_server::NamespacePolicyServiceServer::new(self)
            .max_decoding_message_size(MAX_REQUEST_BYTES)
            .max_encoding_message_size(MAX_NATIVE_POLICY_REPLY_BYTES)
    }

    /// Constructs the companion owner-gated `EntityService` handler sharing this
    /// immutable namespace, verification profile, and quorum backend.
    pub fn entity_rpc(&self) -> ManagedEntityRpc<P> {
        ManagedEntityRpc {
            namespace: self.namespace.clone(),
            verify_profile: self.verify_profile.clone(),
            backend: self.backend.clone(),
            #[cfg(test)]
            clock: self.clock.clone(),
        }
    }

    /// Authenticates Bearer JWT metadata against the bound namespace root and
    /// mints opaque `SealedActor` evidence. Callable before transport body decode.
    pub fn authenticate_namespace_root(
        &self,
        metadata: &MetadataMap,
    ) -> Result<SealedActor, Status> {
        let now = self.now()?;
        authenticate_root_bearer(&self.verify_profile, metadata, now, policy_denied)
    }

    fn now(&self) -> Result<u64, Status> {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return Ok(clock());
        }
        current_epoch_seconds()
    }
}

/// Companion native `EntityService` handler for managed namespace policy mode.
///
/// Explicitly owner-gates `GetEntity` using committed namespace-root
/// `EntityManage` (no legacy fallback). Other entity RPCs authenticate and
/// return `Unimplemented`.
#[derive(Clone)]
pub struct ManagedEntityRpc<P> {
    namespace: NamespaceName,
    verify_profile: VerifyProfile,
    backend: P,
    #[cfg(test)]
    clock: Option<std::sync::Arc<dyn Fn() -> u64 + Send + Sync>>,
}

impl<P: PolicyBackend> ManagedEntityRpc<P> {
    pub fn new(
        namespace: NamespaceName,
        verify_profile: VerifyProfile,
        backend: P,
    ) -> Result<Self, NamespaceRootRequired> {
        let root = verify_profile.namespace_root();
        if root.path().next().is_some() || root.host().split('.').next() != Some(namespace.as_str())
        {
            return Err(NamespaceRootRequired);
        }
        Ok(Self {
            namespace,
            verify_profile,
            backend,
            #[cfg(test)]
            clock: None,
        })
    }

    /// Returns the bounded `EntityServiceServer` for managed namespace policy mode.
    pub fn into_service(self) -> wire::entity_service_server::EntityServiceServer<Self> {
        wire::entity_service_server::EntityServiceServer::new(self)
            .max_decoding_message_size(MAX_REQUEST_BYTES)
            .max_encoding_message_size(MAX_REPLY_BYTES)
    }

    /// Authenticates Bearer JWT metadata against the bound namespace root and
    /// mints opaque `SealedActor` evidence. Callable before transport body decode.
    pub fn authenticate_namespace_root(
        &self,
        metadata: &MetadataMap,
    ) -> Result<SealedActor, Status> {
        let now = self.now()?;
        authenticate_root_bearer(&self.verify_profile, metadata, now, denied)
    }

    fn now(&self) -> Result<u64, Status> {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return Ok(clock());
        }
        current_epoch_seconds()
    }
}

#[tonic::async_trait]
impl<P: PolicyBackend> wire::namespace_policy_service_server::NamespacePolicyService
    for NamespacePolicyRpc<P>
{
    async fn get_policy(
        &self,
        request: Request<wire::GetNamespacePolicyRequest>,
    ) -> Result<Response<wire::NamespacePolicy>, Status> {
        let actor = self.authenticate_namespace_root(request.metadata())?;
        let body = request.into_inner();
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(policy_status(PolicyBackendError::TooLarge));
        }
        let namespace =
            check_bound_namespace(&self.namespace, &body.namespace).map_err(policy_status)?;
        let view = self
            .backend
            .get_policy(namespace, actor)
            .await
            .map_err(policy_status)?;
        let reply = view_to_wire(view)?;
        if reply.encoded_len() > MAX_NATIVE_POLICY_REPLY_BYTES {
            return Err(Status::internal(
                "namespace policy reply exceeds byte budget",
            ));
        }
        Ok(Response::new(reply))
    }

    async fn enroll_binding(
        &self,
        request: Request<wire::EnrollBindingRequest>,
    ) -> Result<Response<wire::PolicyMutationReceipt>, Status> {
        let actor = self.authenticate_namespace_root(request.metadata())?;
        let body = request.into_inner();
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(policy_status(PolicyBackendError::TooLarge));
        }
        let namespace =
            check_bound_namespace(&self.namespace, &body.namespace).map_err(policy_status)?;
        let expected_revision = parse_revision(body.expected_revision)?;
        let principal = body
            .principal
            .ok_or_else(|| policy_status(PolicyBackendError::Invalid))?;
        let principal = parse_principal(&self.verify_profile, principal.issuer, principal.subject)
            .map_err(policy_status)?;
        let grants = parse_wire_grants(self.verify_profile.namespace_root(), body.grants)?;
        let receipt = self
            .backend
            .mutate_policy(
                namespace,
                actor,
                StewardCommand::EnrollBinding {
                    expected_revision,
                    principal,
                    grants,
                },
            )
            .await
            .map_err(policy_status)?;
        Ok(Response::new(receipt_to_wire(receipt)))
    }

    async fn replace_grants(
        &self,
        request: Request<wire::ReplaceGrantsRequest>,
    ) -> Result<Response<wire::PolicyMutationReceipt>, Status> {
        let actor = self.authenticate_namespace_root(request.metadata())?;
        let body = request.into_inner();
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(policy_status(PolicyBackendError::TooLarge));
        }
        let namespace =
            check_bound_namespace(&self.namespace, &body.namespace).map_err(policy_status)?;
        let expected_revision = parse_revision(body.expected_revision)?;
        let binding_id = parse_binding_id(body.binding_id)?;
        let grants = parse_wire_grants(self.verify_profile.namespace_root(), body.grants)?;
        let receipt = self
            .backend
            .mutate_policy(
                namespace,
                actor,
                StewardCommand::ReplaceGrants {
                    expected_revision,
                    binding_id,
                    grants,
                },
            )
            .await
            .map_err(policy_status)?;
        Ok(Response::new(receipt_to_wire(receipt)))
    }

    async fn revoke_binding(
        &self,
        request: Request<wire::RevokeBindingRequest>,
    ) -> Result<Response<wire::PolicyMutationReceipt>, Status> {
        let actor = self.authenticate_namespace_root(request.metadata())?;
        let body = request.into_inner();
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(policy_status(PolicyBackendError::TooLarge));
        }
        let namespace =
            check_bound_namespace(&self.namespace, &body.namespace).map_err(policy_status)?;
        let expected_revision = parse_revision(body.expected_revision)?;
        let binding_id = parse_binding_id(body.binding_id)?;
        let receipt = self
            .backend
            .mutate_policy(
                namespace,
                actor,
                StewardCommand::RevokeBinding {
                    expected_revision,
                    binding_id,
                },
            )
            .await
            .map_err(policy_status)?;
        Ok(Response::new(receipt_to_wire(receipt)))
    }

    async fn regrant_binding(
        &self,
        request: Request<wire::RegrantBindingRequest>,
    ) -> Result<Response<wire::PolicyMutationReceipt>, Status> {
        let actor = self.authenticate_namespace_root(request.metadata())?;
        let body = request.into_inner();
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(policy_status(PolicyBackendError::TooLarge));
        }
        let namespace =
            check_bound_namespace(&self.namespace, &body.namespace).map_err(policy_status)?;
        let expected_revision = parse_revision(body.expected_revision)?;
        let binding_id = parse_binding_id(body.binding_id)?;
        let grants = parse_wire_grants(self.verify_profile.namespace_root(), body.grants)?;
        let receipt = self
            .backend
            .mutate_policy(
                namespace,
                actor,
                StewardCommand::RegrantBinding {
                    expected_revision,
                    binding_id,
                    grants,
                },
            )
            .await
            .map_err(policy_status)?;
        Ok(Response::new(receipt_to_wire(receipt)))
    }
}

#[tonic::async_trait]
impl<P: PolicyBackend> wire::entity_service_server::EntityService for ManagedEntityRpc<P> {
    async fn create_entity(
        &self,
        request: Request<wire::CreateEntityRequest>,
    ) -> Result<Response<wire::Entity>, Status> {
        self.authenticate_namespace_root(request.metadata())?;
        Err(Status::unimplemented(
            "operation unsupported in managed namespace policy mode",
        ))
    }

    async fn get_entity(
        &self,
        request: Request<wire::GetEntityRequest>,
    ) -> Result<Response<wire::Entity>, Status> {
        let actor = self.authenticate_namespace_root(request.metadata())?;
        let body = request.into_inner();
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(entity_status(PolicyBackendError::TooLarge));
        }
        let parsed: GetEntityRequest = body.try_into()?;
        let namespace =
            check_bound_namespace(&self.namespace, &parsed.namespace).map_err(entity_status)?;
        let target =
            crate::service::validate_address::<()>(parsed.address).map_err(|_| invalid())?;
        let entry = self
            .backend
            .get_entity_authorized(
                namespace.clone(),
                target,
                EntityReadScope::NamespaceRoot,
                actor,
            )
            .await
            .map_err(entity_status)?
            .ok_or_else(|| Status::not_found("entity not found"))?;
        let definition = crate::service::from_entry(namespace, entry);
        Ok(Response::new(definition.try_into()?))
    }

    async fn list_entities(
        &self,
        request: Request<wire::ListEntitiesRequest>,
    ) -> Result<Response<wire::ListEntitiesResponse>, Status> {
        self.authenticate_namespace_root(request.metadata())?;
        Err(Status::unimplemented(
            "operation unsupported in managed namespace policy mode",
        ))
    }

    async fn update_entity(
        &self,
        request: Request<wire::UpdateEntityRequest>,
    ) -> Result<Response<wire::Operation>, Status> {
        self.authenticate_namespace_root(request.metadata())?;
        Err(Status::unimplemented(
            "operation unsupported in managed namespace policy mode",
        ))
    }

    async fn delete_entity(
        &self,
        request: Request<wire::DeleteEntityRequest>,
    ) -> Result<Response<wire::Operation>, Status> {
        self.authenticate_namespace_root(request.metadata())?;
        Err(Status::unimplemented(
            "operation unsupported in managed namespace policy mode",
        ))
    }

    async fn get_entity_generation(
        &self,
        request: Request<wire::GetEntityGenerationRequest>,
    ) -> Result<Response<wire::EntityGeneration>, Status> {
        self.authenticate_namespace_root(request.metadata())?;
        Err(Status::unimplemented(
            "operation unsupported in managed namespace policy mode",
        ))
    }
}

fn authenticate_root_bearer(
    verify_profile: &VerifyProfile,
    metadata: &MetadataMap,
    now_epoch_seconds: u64,
    on_denied: fn() -> Status,
) -> Result<SealedActor, Status> {
    if SUPPLEMENTARY_AUTH_HEADERS
        .iter()
        .any(|header| metadata.get(*header).is_some())
    {
        return Err(Status::invalid_argument(
            "supplementary authorization is unsupported",
        ));
    }
    let mut values = metadata.get_all("authorization").iter();
    let value = values.next().ok_or_else(unauthenticated)?;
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
    let root = verify_profile.namespace_root();
    let grant = verify_profile
        .jwt_policy()
        .validate(token, root, now_epoch_seconds)
        .map_err(|error| match error {
            JwtError::ScopeMismatch => on_denied(),
            _ => unauthenticated(),
        })?;
    if !grant.allows(root, Permission::Manage, now_epoch_seconds) {
        return Err(on_denied());
    }
    verify_profile
        .seal_verified_grant(&grant)
        .map_err(|error| match error {
            PolicyAdminError::Unauthenticated | PolicyAdminError::CredentialExpired => {
                unauthenticated()
            }
            _ => on_denied(),
        })
}

fn current_epoch_seconds() -> Result<u64, Status> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| Status::unavailable("authorization clock unavailable"))
}

fn parse_revision(raw: u64) -> Result<PolicyRevision, Status> {
    PolicyRevision::new(raw)
        .map_err(|error| policy_status(PolicyBackendError::from_policy_admin_error(error)))
}

fn parse_binding_id(raw: u64) -> Result<BindingId, Status> {
    BindingId::new(raw)
        .map_err(|error| policy_status(PolicyBackendError::from_policy_admin_error(error)))
}

fn parse_wire_role(raw: i32) -> Result<OperationalRole, PolicyBackendError> {
    match wire::PolicyOperationalRole::try_from(raw) {
        Ok(wire::PolicyOperationalRole::Send) => Ok(OperationalRole::Send),
        Ok(wire::PolicyOperationalRole::Listen) => Ok(OperationalRole::Listen),
        Ok(wire::PolicyOperationalRole::EntityManage) => Ok(OperationalRole::EntityManage),
        _ => Err(PolicyBackendError::Invalid),
    }
}

fn role_to_wire(role: OperationalRole) -> i32 {
    match role {
        OperationalRole::Send => wire::PolicyOperationalRole::Send.into(),
        OperationalRole::Listen => wire::PolicyOperationalRole::Listen.into(),
        OperationalRole::EntityManage => wire::PolicyOperationalRole::EntityManage.into(),
    }
}

fn parse_wire_grants(
    namespace_root: &ResourceScope,
    grants: Vec<wire::PolicyGrant>,
) -> Result<Vec<CanonicalGrant>, Status> {
    let mut parsed = Vec::with_capacity(grants.len());
    for grant in grants {
        let role = parse_wire_role(grant.role).map_err(policy_status)?;
        parsed.push((grant.scope, role));
    }
    parse_canonical_grants(namespace_root, parsed).map_err(policy_status)
}

fn receipt_to_wire(receipt: PolicyMutationReceipt) -> wire::PolicyMutationReceipt {
    wire::PolicyMutationReceipt {
        revision: receipt.revision.get(),
        binding_id: receipt.binding_id.map(BindingId::get),
        binding_epoch: receipt.binding_epoch.map(|epoch| epoch.get()),
    }
}

fn view_to_wire(view: RedactedPolicyView) -> Result<wire::NamespacePolicy, Status> {
    if view
        .encoded_len()
        .map_err(|_| Status::internal("namespace policy reply exceeds byte budget"))?
        > MAX_REPLY_BYTES
    {
        return Err(Status::internal(
            "namespace policy reply exceeds byte budget",
        ));
    }
    Ok(wire::NamespacePolicy {
        cluster: view.cluster,
        group: view.group,
        namespace: view.namespace,
        namespace_root: view.namespace_root,
        verify_profile_id: view.verify_profile_id,
        revision: view.revision,
        steward_ids: view.steward_ids,
        bindings: view
            .bindings
            .into_iter()
            .map(|binding| wire::RedactedPolicyBinding {
                binding_id: binding.binding_id,
                principal_digest: binding.principal_digest.to_vec(),
                is_steward: binding.is_steward,
                epoch: binding.epoch,
                active: binding.active,
                grants: binding
                    .grants
                    .into_iter()
                    .map(|grant| wire::PolicyGrant {
                        scope: grant.scope,
                        role: role_to_wire(grant.role),
                    })
                    .collect(),
            })
            .collect(),
    })
}

fn policy_denied() -> Status {
    Status::permission_denied("namespace policy permission required")
}

fn policy_status(error: PolicyBackendError) -> Status {
    match error {
        PolicyBackendError::Unauthenticated => unauthenticated(),
        PolicyBackendError::Denied => policy_denied(),
        PolicyBackendError::Invalid => Status::invalid_argument("invalid namespace policy request"),
        PolicyBackendError::TooLarge => {
            Status::resource_exhausted("namespace policy payload exceeds byte budget")
        }
        PolicyBackendError::Conflict(PolicyConflictKind::StaleRevision) => {
            Status::failed_precondition("expected namespace policy revision does not match")
        }
        PolicyBackendError::Conflict(
            PolicyConflictKind::DuplicatePrincipal
            | PolicyConflictKind::BindingAlreadyActive
            | PolicyConflictKind::AlreadyBootstrapped,
        ) => Status::already_exists("namespace policy binding conflict"),
        PolicyBackendError::Conflict(PolicyConflictKind::BindingNotFound) => {
            Status::not_found("namespace policy binding not found")
        }
        PolicyBackendError::Conflict(
            PolicyConflictKind::StewardImmutable
            | PolicyConflictKind::BindingRevoked
            | PolicyConflictKind::SlotLimitExceeded
            | PolicyConflictKind::GrantLimitExceeded
            | PolicyConflictKind::CounterOverflow,
        ) => Status::failed_precondition("namespace policy state precondition failed"),
        PolicyBackendError::NotFound => Status::not_found("entity not found"),
        PolicyBackendError::Unavailable => {
            Status::unavailable("namespace policy backend unavailable")
        }
        PolicyBackendError::Unknown => Status::internal(MUTATION_OUTCOME_UNKNOWN),
        PolicyBackendError::Internal => Status::internal("namespace policy operation failed"),
    }
}

fn entity_status(error: PolicyBackendError) -> Status {
    match error {
        PolicyBackendError::Denied => denied(),
        PolicyBackendError::Invalid => invalid(),
        PolicyBackendError::Unavailable => Status::unavailable("entity backend unavailable"),
        PolicyBackendError::Internal => Status::internal("entity operation failed"),
        other => policy_status(other),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use auth::{
        JwtPolicy,
        policy_admin::{
            BindingEpoch, NamespacePolicyRecord, PolicyAuthority, PolicyMutation, VerifyProfileId,
            apply_policy_mutation, authorize_operational, authorize_steward,
        },
    };
    use base64::{
        Engine,
        engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    };
    use domain::{AdminQueue, EntityPath, QueueConfig};
    use ring::{
        rand::SystemRandom,
        signature::{RSA_PKCS1_SHA256, RsaKeyPair},
    };
    use serde_json::json;
    use tonic::Code;

    use super::*;
    use crate::wire::{
        entity_service_server::EntityService as _,
        namespace_policy_service_server::NamespacePolicyService as _,
    };

    const ROOT: &str = "amqps://tenant.servicebus.windows.net";
    const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
    const ISSUER: &str = "https://issuer.example/";
    const AUDIENCE: &str = "urn:switchyard:tenant";
    const NOW: u64 = 150;
    const NOW_MS: u64 = NOW * 1000;

    // Public jsonwebtoken v11.1.0 RSA PKCS1 test-only key material.
    const MODULUS: &str = "yRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTLUTv4l4sggh5_CYYi_cvI-SXVT9kPWSKXxJXBXd_4LkvcPuUakBoAkfh-eiFVMh2VrUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8HoGfG_AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBIMc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi-yUod-j8MtvIj812dkS4QMiRVN_by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQ";
    const PRIVATE_DER: &str = concat!(
        "MIIEpAIBAAKCAQEAyRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTL",
        "UTv4l4sggh5/CYYi/cvI+SXVT9kPWSKXxJXBXd/4LkvcPuUakBoAkfh+eiFVMh2V",
        "rUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8H",
        "oGfG/AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBI",
        "Mc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi+yUod+j8MtvIj812dkS4QMiRVN/",
        "by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQIDAQABAoIBAHREk0I0O9DvECKd",
        "WUpAmF3mY7oY9PNQiu44Yaf+AoSuyRpRUGTMIgc3u3eivOE8ALX0BmYUO5JtuRNZ",
        "Dpvt4SAwqCnVUinIf6C+eH/wSurCpapSM0BAHp4aOA7igptyOMgMPYBHNA1e9A7j",
        "E0dCxKWMl3DSWNyjQTk4zeRGEAEfbNjHrq6YCtjHSZSLmWiG80hnfnYos9hOr5Jn",
        "LnyS7ZmFE/5P3XVrxLc/tQ5zum0R4cbrgzHiQP5RgfxGJaEi7XcgherCCOgurJSS",
        "bYH29Gz8u5fFbS+Yg8s+OiCss3cs1rSgJ9/eHZuzGEdUZVARH6hVMjSuwvqVTFaE",
        "8AgtleECgYEA+uLMn4kNqHlJS2A5uAnCkj90ZxEtNm3E8hAxUrhssktY5XSOAPBl",
        "xyf5RuRGIImGtUVIr4HuJSa5TX48n3Vdt9MYCprO/iYl6moNRSPt5qowIIOJmIjY",
        "2mqPDfDt/zw+fcDD3lmCJrFlzcnh0uea1CohxEbQnL3cypeLt+WbU6kCgYEAzSp1",
        "9m1ajieFkqgoB0YTpt/OroDx38vvI5unInJlEeOjQ+oIAQdN2wpxBvTrRorMU6P0",
        "7mFUbt1j+Co6CbNiw+X8HcCaqYLR5clbJOOWNR36PuzOpQLkfK8woupBxzW9B8gZ",
        "mY8rB1mbJ+/WTPrEJy6YGmIEBkWylQ2VpW8O4O0CgYEApdbvvfFBlwD9YxbrcGz7",
        "MeNCFbMz+MucqQntIKoKJ91ImPxvtc0y6e/Rhnv0oyNlaUOwJVu0yNgNG117w0g4",
        "t/+Q38mvVC5xV7/cn7x9UMFk6MkqVir3dYGEqIl/OP1grY2Tq9HtB5iyG9L8NIam",
        "QOLMyUqqMUILxdthHyFmiGkCgYEAn9+PjpjGMPHxL0gj8Q8VbzsFtou6b1deIRRA",
        "2CHmSltltR1gYVTMwXxQeUhPMmgkMqUXzs4/WijgpthY44hK1TaZEKIuoxrS70nJ",
        "4WQLf5a9k1065fDsFZD6yGjdGxvwEmlGMZgTwqV7t1I4X0Ilqhav5hcs5apYL7gn",
        "PYPeRz0CgYALHCj/Ji8XSsDoF/MhVhnGdIs2P99NNdmo3R2Pv0CuZbDKMU559LJH",
        "UvrKS8WkuWRDuKrz1W/EQKApFjDGpdqToZqriUFQzwy7mR3ayIiogzNtHcvbDHx8",
        "oFnGY0OFksX/ye0/XGpy2SFxYRwGU98HPYeBvAQQrVjdkzfy7BmXQQ==",
    );

    fn sign_token(subject: &str, iat: u64, exp: u64) -> String {
        let header = json!({"alg": "RS256", "kid": "key-1", "typ": "switchyard+jwt"});
        let claims = json!({
            "iss": ISSUER,
            "sub": subject,
            "aud": AUDIENCE,
            "iat": iat,
            "exp": exp
        });
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let key = RsaKeyPair::from_der(&STANDARD.decode(PRIVATE_DER).unwrap()).unwrap();
        let mut signature = vec![0; key.public().modulus_len()];
        key.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input.as_bytes(),
            &mut signature,
        )
        .unwrap();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    fn verify_profile() -> VerifyProfile {
        let policy = JwtPolicy::from_json(
            &json!({
                "version": 1,
                "issuer": ISSUER,
                "audience": AUDIENCE,
                "keys": [{"kid": "key-1", "kty": "RSA", "alg": "RS256", "use": "sig", "n": MODULUS, "e": "AQAB"}],
                "bindings": [
                    {"subject": "steward", "scope": ROOT, "permissions": ["manage"]},
                    {"subject": "root-op", "scope": ROOT, "permissions": ["manage"]},
                    {"subject": "entity-op", "scope": ORDERS, "permissions": ["manage"]},
                    {"subject": "legacy-mgr", "scope": ROOT, "permissions": ["manage"]},
                    {
                        "subject": "foreign",
                        "scope": "amqps://other.servicebus.windows.net",
                        "permissions": ["manage"]
                    }
                ]
            })
            .to_string(),
        )
        .unwrap();
        VerifyProfile::new(
            VerifyProfileId::new("profile-1").unwrap(),
            policy,
            ResourceScope::parse(ROOT).unwrap(),
        )
        .unwrap()
    }

    #[derive(Clone)]
    struct InMemoryPolicyOwner {
        authority: PolicyAuthority,
        profile: VerifyProfile,
        record: Arc<Mutex<NamespacePolicyRecord>>,
        forced_error: Arc<Mutex<Option<PolicyBackendError>>>,
    }

    impl InMemoryPolicyOwner {
        fn new(profile: VerifyProfile) -> Self {
            let authority = PolicyAuthority::new(
                "cluster-1",
                "group-1",
                "tenant",
                profile.namespace_root().clone(),
                profile.id().clone(),
            )
            .unwrap();
            let steward = profile.principal_for_subject("steward").unwrap();
            let (record, _) = apply_policy_mutation(
                &authority,
                &profile,
                None,
                &PolicyMutation::Bootstrap {
                    authority: authority.clone(),
                    stewards: vec![steward],
                },
                NOW_MS,
            )
            .unwrap();
            Self {
                authority,
                profile,
                record: Arc::new(Mutex::new(record)),
                forced_error: Arc::new(Mutex::new(None)),
            }
        }
    }

    impl PolicyBackend for InMemoryPolicyOwner {
        async fn get_policy(
            &self,
            namespace: NamespaceName,
            actor: SealedActor,
        ) -> Result<RedactedPolicyView, PolicyBackendError> {
            if let Some(error) = self.forced_error.lock().unwrap().take() {
                return Err(error);
            }
            if namespace.as_str() != self.authority.namespace() {
                return Err(PolicyBackendError::Denied);
            }
            let record = self.record.lock().unwrap();
            authorize_steward(&self.authority, &record, &actor, NOW_MS)
                .map_err(PolicyBackendError::from_policy_admin_error)?;
            record
                .redacted_view()
                .map_err(PolicyBackendError::from_policy_admin_error)
        }

        async fn mutate_policy(
            &self,
            namespace: NamespaceName,
            actor: SealedActor,
            command: StewardCommand,
        ) -> Result<PolicyMutationReceipt, PolicyBackendError> {
            if let Some(error) = self.forced_error.lock().unwrap().take() {
                return Err(error);
            }
            if namespace.as_str() != self.authority.namespace() {
                return Err(PolicyBackendError::Denied);
            }
            let mut record = self.record.lock().unwrap();
            let (next, receipt) = apply_policy_mutation(
                &self.authority,
                &self.profile,
                Some(&record),
                &PolicyMutation::Steward { actor, command },
                NOW_MS,
            )
            .map_err(PolicyBackendError::from_policy_admin_error)?;
            *record = next;
            Ok(receipt)
        }

        async fn get_entity_authorized(
            &self,
            namespace: NamespaceName,
            target: crate::EntityTarget,
            scope: EntityReadScope,
            actor: SealedActor,
        ) -> Result<Option<domain::AdminCatalogEntry>, PolicyBackendError> {
            if let Some(error) = self.forced_error.lock().unwrap().take() {
                return Err(error);
            }
            if namespace.as_str() != self.authority.namespace() {
                return Err(PolicyBackendError::Denied);
            }
            let required_scope = match scope {
                EntityReadScope::NamespaceRoot => self.authority.namespace_root().clone(),
                EntityReadScope::CanonicalRoute => ResourceScope::entity(
                    self.authority.namespace_root().host(),
                    target.path().as_str(),
                )
                .map_err(|_| PolicyBackendError::Invalid)?,
            };
            let record = self.record.lock().unwrap();
            authorize_operational(
                &self.authority,
                &record,
                &actor,
                &required_scope,
                OperationalRole::EntityManage,
                NOW_MS,
            )
            .map_err(PolicyBackendError::from_policy_admin_error)?;
            if target.path().as_str() == "orders" {
                Ok(Some(domain::AdminCatalogEntry::Queue(AdminQueue {
                    path: EntityPath::new("orders").unwrap(),
                    config: QueueConfig::default(),
                })))
            } else {
                Ok(None)
            }
        }
    }

    fn bearer<T>(body: T, token: &str) -> Request<T> {
        let mut req = Request::new(body);
        req.metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
        req
    }

    #[tokio::test]
    async fn native_policy_rpc_maps_crud_owner_gated_get_and_distinct_errors() {
        let profile = verify_profile();
        let owner = InMemoryPolicyOwner::new(profile.clone());
        let mut rpc = NamespacePolicyRpc::new(
            NamespaceName::new("tenant").unwrap(),
            profile,
            owner.clone(),
        )
        .unwrap();
        rpc.clock = Some(Arc::new(|| NOW));
        let entity_rpc = rpc.entity_rpc();

        let steward_jwt = sign_token("steward", 100, 200);
        let root_op_jwt = sign_token("root-op", 100, 200);
        let entity_op_jwt = sign_token("entity-op", 100, 200);
        let legacy_jwt = sign_token("legacy-mgr", 100, 200);

        // Unauthenticated fails before backend.
        let unauth = rpc
            .get_policy(Request::new(wire::GetNamespacePolicyRequest {
                namespace: "tenant".into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(unauth.code(), Code::Unauthenticated);

        // Legacy root Manage without stewardship is denied with zero disclosure.
        let denied_legacy = rpc
            .get_policy(bearer(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &legacy_jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(denied_legacy.code(), Code::PermissionDenied);

        // Steward GetPolicy succeeds and returns redacted 32-byte digest (no raw principal).
        let policy = rpc
            .get_policy(bearer(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_jwt,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(policy.revision, 1);
        assert_eq!(policy.steward_ids, vec![1]);
        assert_eq!(policy.bindings.len(), 1);
        assert_eq!(policy.bindings[0].principal_digest.len(), 32);

        // Foreign namespace refuses with PermissionDenied.
        assert_eq!(
            rpc.get_policy(bearer(
                wire::GetNamespacePolicyRequest {
                    namespace: "other".into(),
                },
                &steward_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied
        );

        // Enroll root-op with namespace-root EntityManage.
        let enroll = rpc
            .enroll_binding(bearer(
                wire::EnrollBindingRequest {
                    namespace: "tenant".into(),
                    expected_revision: 1,
                    principal: Some(wire::PolicyPrincipal {
                        issuer: ISSUER.into(),
                        subject: "root-op".into(),
                    }),
                    grants: vec![wire::PolicyGrant {
                        scope: ROOT.into(),
                        role: wire::PolicyOperationalRole::EntityManage.into(),
                    }],
                },
                &steward_jwt,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(enroll.revision, 2);
        assert_eq!(enroll.binding_id, Some(2));
        assert_eq!(enroll.binding_epoch, Some(BindingEpoch::INITIAL.get()));

        // Stale revision refuses with FailedPrecondition.
        let stale = rpc
            .revoke_binding(bearer(
                wire::RevokeBindingRequest {
                    namespace: "tenant".into(),
                    expected_revision: 1,
                    binding_id: 2,
                },
                &steward_jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(stale.code(), Code::FailedPrecondition);

        // Owner-gated GetEntity succeeds for root-op, denies entity-op and steward.
        let got = entity_rpc
            .get_entity(bearer(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &root_op_jwt,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.path, "orders");
        assert_eq!(
            entity_rpc
                .get_entity(bearer(
                    wire::GetEntityRequest {
                        namespace: "tenant".into(),
                        path: "orders".into(),
                        ..Default::default()
                    },
                    &entity_op_jwt,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            entity_rpc
                .get_entity(bearer(
                    wire::GetEntityRequest {
                        namespace: "tenant".into(),
                        path: "orders".into(),
                        ..Default::default()
                    },
                    &steward_jwt,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );

        // Steward revokes root-op -> next GetEntity denies immediately.
        let revoked = rpc
            .revoke_binding(bearer(
                wire::RevokeBindingRequest {
                    namespace: "tenant".into(),
                    expected_revision: 2,
                    binding_id: 2,
                },
                &steward_jwt,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(revoked.revision, 3);
        assert_eq!(
            entity_rpc
                .get_entity(bearer(
                    wire::GetEntityRequest {
                        namespace: "tenant".into(),
                        path: "orders".into(),
                        ..Default::default()
                    },
                    &root_op_jwt,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );

        // Unavailable vs Unknown remain distinct.
        *owner.forced_error.lock().unwrap() = Some(PolicyBackendError::Unavailable);
        assert_eq!(
            rpc.get_policy(bearer(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::Unavailable
        );
        *owner.forced_error.lock().unwrap() = Some(PolicyBackendError::Unknown);
        let unknown = rpc
            .regrant_binding(bearer(
                wire::RegrantBindingRequest {
                    namespace: "tenant".into(),
                    expected_revision: 3,
                    binding_id: 2,
                    grants: vec![wire::PolicyGrant {
                        scope: ROOT.into(),
                        role: wire::PolicyOperationalRole::EntityManage.into(),
                    }],
                },
                &steward_jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(unknown.code(), Code::Internal);
        assert_eq!(unknown.message(), MUTATION_OUTCOME_UNKNOWN);
    }

    #[test]
    fn native_policy_view_to_wire_allows_protobuf_margin_and_rejects_over_budget_as_internal() {
        use auth::policy_admin::{
            MAX_BINDING_SLOTS, MAX_GRANTS_PER_BINDING, RedactedBindingView, RedactedGrantView,
        };

        // Construct a valid policy in the ~64.7 KiB canonical view band whose
        // protobuf encoding exceeds 64 KiB due to 10-byte varints and 2-byte
        // protobuf length prefixes on >=128-byte scopes.
        let near_budget_bindings: Vec<RedactedBindingView> = (0..49u64)
            .map(|id| RedactedBindingView {
                binding_id: u64::MAX - id,
                principal_digest: [id as u8; 32],
                is_steward: true,
                epoch: u64::MAX,
                active: true,
                grants: (0..MAX_GRANTS_PER_BINDING)
                    .map(|g| RedactedGrantView {
                        scope: format!("{ROOT}/{}-{g:02}", "s".repeat(112)),
                        role: OperationalRole::EntityManage,
                    })
                    .collect(),
            })
            .collect();
        let near_budget_view = RedactedPolicyView {
            cluster: "cluster-1".into(),
            group: "group-1".into(),
            namespace: "tenant".into(),
            namespace_root: ROOT.into(),
            verify_profile_id: "profile-1".into(),
            revision: u64::MAX,
            steward_ids: vec![u64::MAX],
            bindings: near_budget_bindings,
        };
        let canonical_len = near_budget_view.encoded_len().unwrap();
        assert!(
            canonical_len <= MAX_REPLY_BYTES && canonical_len > MAX_REPLY_BYTES - 2048,
            "expected near-64 KiB canonical view, got {canonical_len}"
        );
        let wire_view = view_to_wire(near_budget_view).expect("near-budget view must encode");
        assert!(
            wire_view.encoded_len() > MAX_REPLY_BYTES,
            "expected protobuf framing to exceed 64 KiB, got {}",
            wire_view.encoded_len()
        );
        assert!(wire_view.encoded_len() <= MAX_NATIVE_POLICY_REPLY_BYTES);

        // Over-budget canonical view (> 64 KiB postcard) MUST fail as Internal, never ResourceExhausted.
        let oversized_bindings: Vec<RedactedBindingView> = (1..=MAX_BINDING_SLOTS as u64)
            .map(|id| RedactedBindingView {
                binding_id: id,
                principal_digest: [id as u8; 32],
                is_steward: false,
                epoch: 1,
                active: true,
                grants: (0..MAX_GRANTS_PER_BINDING)
                    .map(|g| RedactedGrantView {
                        scope: format!("{ROOT}/{}-{g:02}", "x".repeat(160)),
                        role: OperationalRole::Send,
                    })
                    .collect(),
            })
            .collect();
        let oversized_view = RedactedPolicyView {
            cluster: "cluster-1".into(),
            group: "group-1".into(),
            namespace: "tenant".into(),
            namespace_root: ROOT.into(),
            verify_profile_id: "profile-1".into(),
            revision: 65,
            steward_ids: vec![1],
            bindings: oversized_bindings,
        };
        assert!(oversized_view.encoded_len().unwrap() > MAX_REPLY_BYTES);
        let err = view_to_wire(oversized_view).unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    }
}
