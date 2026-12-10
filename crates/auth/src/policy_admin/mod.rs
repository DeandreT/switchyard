//! Bounded, deterministic namespace RBAC policy state and authorization kernel.
//!
//! This module implements the V1 namespace policy schema, canonical binary
//! persistence codecs, least-privilege stewardship and operational role
//! evaluation, redacted read views, and opaque verified actor evidence.
//!
//! It performs no network discovery, key/CA provisioning, external provider
//! calls, or ambient wall-clock reads.

mod codec;
mod engine;
mod model;
#[cfg(feature = "workload-tls")]
pub mod transport;

#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use engine::{
    PolicyMutation, PolicyMutationReceipt, StewardCommand, apply_policy_mutation,
    authorize_operational, authorize_operational_any, authorize_steward,
};
pub use model::{
    AuthorizedBinding, BindingEpoch, BindingId, BindingKind, BindingSlot, BindingState,
    CanonicalGrant, MAX_BINDING_SLOTS, MAX_GRANTS_PER_BINDING, MAX_IDENTIFIER_BYTES,
    MAX_ISSUER_BYTES, MAX_PROFILE_ID_BYTES, MAX_RECORD_BYTES, MAX_REPLY_BYTES, MAX_REQUEST_BYTES,
    MAX_SCOPE_BYTES, MAX_SEALED_ACTOR_BYTES, MAX_STEWARDS, MAX_SUBJECT_BYTES, MIN_STEWARDS,
    NamespacePolicyRecord, OperationalRole, POLICY_RECORD_VERSION, PolicyAuthority, PolicyRevision,
    PrincipalTuple, RedactedBindingView, RedactedGrantView, RedactedPolicyView, SealedActor,
    VerifyProfile, VerifyProfileId,
};

/// Static, public-safe error categories. Never echoes credentials, principals,
/// current policy revisions, or target binding existence on denial.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq, Serialize, Deserialize)]
pub enum PolicyAdminError {
    #[error("operation requires verified actor evidence")]
    Unauthenticated,
    #[error("verified actor credential is not valid at authoritative owner time")]
    CredentialExpired,
    #[error("operation is not authorized by committed namespace policy")]
    Denied,
    #[error("retained binding epoch no longer matches committed namespace policy")]
    BindingEpochMismatch,
    #[error("expected namespace policy revision does not match current committed revision")]
    StaleRevision,
    #[error("namespace policy has already been bootstrapped")]
    AlreadyBootstrapped,
    #[error("committed namespace policy is unavailable")]
    PolicyUnavailable,
    #[error("namespace policy authority does not match the immutable placement")]
    AuthorityMismatch,
    #[error("target binding does not exist")]
    BindingNotFound,
    #[error("steward bindings are immutable in V1")]
    StewardImmutable,
    #[error("target binding is revoked")]
    BindingRevoked,
    #[error("target binding is already active")]
    BindingAlreadyActive,
    #[error("principal tuple is already bound in this namespace")]
    DuplicatePrincipal,
    #[error("namespace policy has reached the 64-slot binding capacity")]
    SlotLimitExceeded,
    #[error("binding exceeds the 8-grant limit")]
    GrantLimitExceeded,
    #[error("namespace policy record or message exceeds its byte budget")]
    TooLarge,
    #[error("namespace policy input violates schema bounds or canonical form")]
    InvalidInput,
    #[error("namespace policy version is unsupported")]
    UnknownVersion,
    #[error("namespace policy role is unsupported")]
    UnknownRole,
    #[error("namespace policy encoding is not canonical")]
    NonCanonical,
    #[error("namespace policy encoding is malformed")]
    Malformed,
    #[error("namespace policy monotonic counter overflowed")]
    CounterOverflow,
    #[error("operation is unsupported in managed namespace policy mode")]
    UnsupportedOperation,
    #[error("principal is outside the configured verification profile")]
    ProfileMismatch,
}
