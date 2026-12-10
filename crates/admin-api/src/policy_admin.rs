//! Transport-neutral contract and bounded input validation shared by the
//! opt-in native gRPC and Atom HTTPS namespace-policy adapters.
//!
//! Both adapters bind actor and namespace at authenticated ingress and delegate
//! all policy reads, CAS mutations, and owner-gated operational entity reads to
//! one [`PolicyBackend`] backed by the consensus owner.

use std::{fmt, future::Future};

use auth::{
    ResourceScope,
    policy_admin::{
        CanonicalGrant, MAX_GRANTS_PER_BINDING, MAX_ISSUER_BYTES, MAX_SCOPE_BYTES,
        MAX_SUBJECT_BYTES, OperationalRole, PolicyAdminError, PolicyMutationReceipt,
        PrincipalTuple, RedactedPolicyView, SealedActor, StewardCommand, VerifyProfile,
    },
};
use domain::{AdminCatalogEntry, NamespaceName};

use crate::{EntityTarget, rpc::BackendErrorKind};

/// Required committed `EntityManage` scope for an owner-gated operational
/// entity definition read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EntityReadScope {
    /// Native `EntityService::GetEntity`: requires committed namespace-root
    /// `EntityManage` at the quorum owner.
    NamespaceRoot,
    /// Atom definition `GET`: requires committed `EntityManage` at the
    /// canonical entity or subscription route scope at the quorum owner.
    CanonicalRoute,
}

/// Public-safe conflict categories returned only after authoritative steward
/// authorization has succeeded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PolicyConflictKind {
    StaleRevision,
    DuplicatePrincipal,
    BindingNotFound,
    StewardImmutable,
    BindingRevoked,
    BindingAlreadyActive,
    SlotLimitExceeded,
    GrantLimitExceeded,
    AlreadyBootstrapped,
    CounterOverflow,
}

/// Public-safe, transport-independent outcome categories for namespace-policy
/// administration and owner-gated operational reads.
///
/// Never carries raw backend messages, bearer tokens, principal strings,
/// current revisions, or target binding existence on denial.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PolicyBackendError {
    /// Missing, malformed, invalid, or expired verified actor credential.
    Unauthenticated,
    /// Denied by namespace boundary, route scope, or committed namespace policy.
    Denied,
    /// Structurally invalid input, non-canonical scope, or out-of-profile target.
    Invalid,
    /// Wire request, field, or reply exceeds the bounded V1 byte budget.
    TooLarge,
    /// Expected revision or binding state conflict (authorized writers only).
    Conflict(PolicyConflictKind),
    /// Operational entity definition does not exist.
    NotFound,
    /// Pre-admission unavailable (quorum/owner unavailable, policy not
    /// bootstrapped, authority mismatch, or listener retiring).
    Unavailable,
    /// Post-admission ambiguous outcome; mutation may have committed or applied.
    /// Callers must not automatically resubmit.
    Unknown,
    /// Unclassified internal error.
    Internal,
}

impl fmt::Display for PolicyBackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unauthenticated => f.write_str("valid bearer credential required"),
            Self::Denied => f.write_str("namespace policy permission required"),
            Self::Invalid => f.write_str("invalid namespace policy request"),
            Self::TooLarge => f.write_str("namespace policy payload exceeds byte budget"),
            Self::Conflict(PolicyConflictKind::StaleRevision) => {
                f.write_str("expected namespace policy revision does not match")
            }
            Self::Conflict(_) => f.write_str("namespace policy state conflict"),
            Self::NotFound => f.write_str("entity not found"),
            Self::Unavailable => f.write_str("namespace policy backend unavailable"),
            Self::Unknown => f.write_str(crate::rpc::MUTATION_OUTCOME_UNKNOWN),
            Self::Internal => f.write_str("namespace policy operation failed"),
        }
    }
}

impl std::error::Error for PolicyBackendError {}

impl PolicyBackendError {
    /// Classifies a committed policy-kernel error without disclosing private state.
    pub const fn from_policy_admin_error(error: PolicyAdminError) -> Self {
        match error {
            PolicyAdminError::Unauthenticated | PolicyAdminError::CredentialExpired => {
                Self::Unauthenticated
            }
            PolicyAdminError::Denied | PolicyAdminError::BindingEpochMismatch => Self::Denied,
            PolicyAdminError::StaleRevision => Self::Conflict(PolicyConflictKind::StaleRevision),
            PolicyAdminError::DuplicatePrincipal => {
                Self::Conflict(PolicyConflictKind::DuplicatePrincipal)
            }
            PolicyAdminError::BindingNotFound => {
                Self::Conflict(PolicyConflictKind::BindingNotFound)
            }
            PolicyAdminError::StewardImmutable => {
                Self::Conflict(PolicyConflictKind::StewardImmutable)
            }
            PolicyAdminError::BindingRevoked => Self::Conflict(PolicyConflictKind::BindingRevoked),
            PolicyAdminError::BindingAlreadyActive => {
                Self::Conflict(PolicyConflictKind::BindingAlreadyActive)
            }
            PolicyAdminError::SlotLimitExceeded => {
                Self::Conflict(PolicyConflictKind::SlotLimitExceeded)
            }
            PolicyAdminError::GrantLimitExceeded => {
                Self::Conflict(PolicyConflictKind::GrantLimitExceeded)
            }
            PolicyAdminError::AlreadyBootstrapped => {
                Self::Conflict(PolicyConflictKind::AlreadyBootstrapped)
            }
            PolicyAdminError::CounterOverflow => {
                Self::Conflict(PolicyConflictKind::CounterOverflow)
            }
            PolicyAdminError::TooLarge => Self::TooLarge,
            PolicyAdminError::PolicyUnavailable | PolicyAdminError::AuthorityMismatch => {
                Self::Unavailable
            }
            PolicyAdminError::InvalidInput
            | PolicyAdminError::UnknownVersion
            | PolicyAdminError::UnknownRole
            | PolicyAdminError::NonCanonical
            | PolicyAdminError::Malformed
            | PolicyAdminError::UnsupportedOperation
            | PolicyAdminError::ProfileMismatch => Self::Invalid,
        }
    }

    /// Classifies a generic [`BackendErrorKind`] into [`PolicyBackendError`].
    pub const fn from_backend_kind(kind: BackendErrorKind) -> Self {
        match kind {
            BackendErrorKind::InvalidArgument => Self::Invalid,
            BackendErrorKind::NotFound => Self::NotFound,
            BackendErrorKind::AlreadyExists => {
                Self::Conflict(PolicyConflictKind::DuplicatePrincipal)
            }
            BackendErrorKind::FailedPrecondition => {
                Self::Conflict(PolicyConflictKind::StaleRevision)
            }
            BackendErrorKind::Unavailable => Self::Unavailable,
            BackendErrorKind::MutationOutcomeUnknown => Self::Unknown,
            BackendErrorKind::Internal => Self::Internal,
        }
    }
}

/// Quorum-owned namespace policy and owner-gated operational entity read backend.
///
/// Implementations forward ingress-sealed [`SealedActor`] evidence (carrying no
/// bearer tokens or key material) to the consensus owner, which authoritatively
/// re-checks expiry, immutable placement authority, and committed RBAC policy
/// before any read or write effect.
pub trait PolicyBackend: Clone + Send + Sync + 'static {
    fn get_policy(
        &self,
        namespace: NamespaceName,
        actor: SealedActor,
    ) -> impl Future<Output = Result<RedactedPolicyView, PolicyBackendError>> + Send;

    fn mutate_policy(
        &self,
        namespace: NamespaceName,
        actor: SealedActor,
        command: StewardCommand,
    ) -> impl Future<Output = Result<PolicyMutationReceipt, PolicyBackendError>> + Send;

    fn get_entity_authorized(
        &self,
        namespace: NamespaceName,
        target: EntityTarget,
        scope: EntityReadScope,
        actor: SealedActor,
    ) -> impl Future<Output = Result<Option<AdminCatalogEntry>, PolicyBackendError>> + Send;
}

/// Supplementary authorization headers refused on all managed policy routes.
pub(crate) const SUPPLEMENTARY_AUTH_HEADERS: &[&str] = &[
    "servicebussupplementaryauthorization",
    "servicebusdlqsupplementaryauthorization",
    "servicebus-supplementaryauthorization",
    "servicebus-dlq-supplementaryauthorization",
];

pub(crate) fn check_bound_namespace(
    expected: &NamespaceName,
    actual: &str,
) -> Result<NamespaceName, PolicyBackendError> {
    let parsed = NamespaceName::new(actual).map_err(|_| PolicyBackendError::Invalid)?;
    if parsed.as_str() != actual {
        return Err(PolicyBackendError::Invalid);
    }
    if &parsed != expected {
        return Err(PolicyBackendError::Denied);
    }
    Ok(parsed)
}

/// Parses a target principal tuple pinned to `verify_profile.id()`.
///
/// Deliberately checks only syntax and length bounds here; profile membership
/// (`VerifyProfile::contains_principal`) runs at the owner AFTER steward
/// authorization so unauthorized callers cannot probe configured subjects.
pub(crate) fn parse_principal(
    verify_profile: &VerifyProfile,
    issuer: String,
    subject: String,
) -> Result<PrincipalTuple, PolicyBackendError> {
    if issuer.len() > MAX_ISSUER_BYTES || subject.len() > MAX_SUBJECT_BYTES {
        return Err(PolicyBackendError::TooLarge);
    }
    PrincipalTuple::new(verify_profile.id().clone(), issuer, subject)
        .map_err(PolicyBackendError::from_policy_admin_error)
}

/// Parses and canonicalizes one `(scope, role)` grant inside `namespace_root`.
/// Rejects non-canonical URI aliases (uppercase, trailing slash, percent-escape)
/// and cross-namespace scopes.
pub(crate) fn parse_canonical_grant(
    namespace_root: &ResourceScope,
    raw_scope: &str,
    role: OperationalRole,
) -> Result<CanonicalGrant, PolicyBackendError> {
    if raw_scope.len() > MAX_SCOPE_BYTES {
        return Err(PolicyBackendError::TooLarge);
    }
    let scope = ResourceScope::parse(raw_scope).map_err(|_| PolicyBackendError::Invalid)?;
    if scope.canonical_uri() != raw_scope {
        return Err(PolicyBackendError::Invalid);
    }
    CanonicalGrant::new(namespace_root, scope, role).map_err(|error| match error {
        PolicyAdminError::TooLarge => PolicyBackendError::TooLarge,
        // A cross-namespace scope in a client request is invalid input, not a
        // persisted-authority outage.
        PolicyAdminError::AuthorityMismatch => PolicyBackendError::Invalid,
        other => PolicyBackendError::from_policy_admin_error(other),
    })
}

/// Parses, bounds, sorts, and deduplicates operational grants for one binding.
pub(crate) fn parse_canonical_grants(
    namespace_root: &ResourceScope,
    raw: impl IntoIterator<Item = (String, OperationalRole)>,
) -> Result<Vec<CanonicalGrant>, PolicyBackendError> {
    let mut grants = Vec::new();
    for (raw_scope, role) in raw {
        if grants.len() >= MAX_GRANTS_PER_BINDING {
            return Err(PolicyBackendError::Conflict(
                PolicyConflictKind::GrantLimitExceeded,
            ));
        }
        grants.push(parse_canonical_grant(namespace_root, &raw_scope, role)?);
    }
    if grants.is_empty() {
        return Err(PolicyBackendError::Invalid);
    }
    grants.sort();
    for pair in grants.windows(2) {
        if pair[0] == pair[1] {
            return Err(PolicyBackendError::Invalid);
        }
    }
    Ok(grants)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> ResourceScope {
        ResourceScope::parse("amqps://tenant.servicebus.windows.net").unwrap()
    }

    #[test]
    fn canonical_grant_parser_rejects_aliases_cross_namespace_duplicates_and_bounds() {
        let root = root();
        // Exact canonical root and entity scopes pass.
        let grants = parse_canonical_grants(
            &root,
            [
                (
                    "amqps://tenant.servicebus.windows.net/orders".to_owned(),
                    OperationalRole::EntityManage,
                ),
                (
                    "amqps://tenant.servicebus.windows.net".to_owned(),
                    OperationalRole::Send,
                ),
            ],
        )
        .unwrap();
        assert_eq!(grants.len(), 2);

        // Non-canonical aliases (uppercase, trailing slash) refuse.
        assert_eq!(
            parse_canonical_grant(
                &root,
                "amqps://tenant.servicebus.windows.net/Orders",
                OperationalRole::Send,
            ),
            Err(PolicyBackendError::Invalid)
        );
        assert_eq!(
            parse_canonical_grant(
                &root,
                "amqps://tenant.servicebus.windows.net/orders/",
                OperationalRole::Send,
            ),
            Err(PolicyBackendError::Invalid)
        );

        // Cross-namespace scope refuses as Invalid (not Unavailable).
        assert_eq!(
            parse_canonical_grant(
                &root,
                "amqps://other.servicebus.windows.net/orders",
                OperationalRole::Send,
            ),
            Err(PolicyBackendError::Invalid)
        );

        // Oversize scope refuses as TooLarge.
        let huge = format!(
            "amqps://tenant.servicebus.windows.net/{}",
            "a".repeat(MAX_SCOPE_BYTES)
        );
        assert_eq!(
            parse_canonical_grant(&root, &huge, OperationalRole::Send),
            Err(PolicyBackendError::TooLarge)
        );

        // Empty and duplicate grants refuse.
        assert_eq!(
            parse_canonical_grants(&root, std::iter::empty()),
            Err(PolicyBackendError::Invalid)
        );
        assert_eq!(
            parse_canonical_grants(
                &root,
                [
                    (
                        "amqps://tenant.servicebus.windows.net/orders".to_owned(),
                        OperationalRole::Send,
                    ),
                    (
                        "amqps://tenant.servicebus.windows.net/orders".to_owned(),
                        OperationalRole::Send,
                    ),
                ],
            ),
            Err(PolicyBackendError::Invalid)
        );

        // Exceeding 8 grants refuses with GrantLimitExceeded.
        let nine = (0..=MAX_GRANTS_PER_BINDING).map(|i| {
            (
                format!("amqps://tenant.servicebus.windows.net/q{i}"),
                OperationalRole::Send,
            )
        });
        assert_eq!(
            parse_canonical_grants(&root, nine),
            Err(PolicyBackendError::Conflict(
                PolicyConflictKind::GrantLimitExceeded
            ))
        );
    }

    #[test]
    fn bound_namespace_rejects_foreign_and_non_canonical_names() {
        let bound = NamespaceName::new("tenant").unwrap();
        assert_eq!(check_bound_namespace(&bound, "tenant"), Ok(bound.clone()));
        assert_eq!(
            check_bound_namespace(&bound, "other"),
            Err(PolicyBackendError::Denied)
        );
        assert_eq!(
            check_bound_namespace(&bound, "TENANT"),
            Err(PolicyBackendError::Invalid)
        );
        assert_eq!(
            check_bound_namespace(&bound, ""),
            Err(PolicyBackendError::Invalid)
        );
    }

    #[test]
    fn policy_admin_error_mapping_preserves_distinct_outcomes() {
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::Unauthenticated),
            PolicyBackendError::Unauthenticated
        );
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::CredentialExpired),
            PolicyBackendError::Unauthenticated
        );
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::Denied),
            PolicyBackendError::Denied
        );
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::BindingEpochMismatch),
            PolicyBackendError::Denied
        );
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::StaleRevision),
            PolicyBackendError::Conflict(PolicyConflictKind::StaleRevision)
        );
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::TooLarge),
            PolicyBackendError::TooLarge
        );
        assert_eq!(
            PolicyBackendError::from_policy_admin_error(PolicyAdminError::PolicyUnavailable),
            PolicyBackendError::Unavailable
        );
        assert_eq!(
            PolicyBackendError::from_backend_kind(BackendErrorKind::MutationOutcomeUnknown),
            PolicyBackendError::Unknown
        );
    }
}
