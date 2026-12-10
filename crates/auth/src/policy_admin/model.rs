use std::{collections::BTreeSet, fmt};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

use crate::{AccessGrant, JwtError, JwtPolicy, Permission, PermissionSet, ResourceScope};

use super::PolicyAdminError;

pub const POLICY_RECORD_VERSION: u32 = 1;
pub const MAX_RECORD_BYTES: usize = 64 * 1024;
pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
pub const MAX_REPLY_BYTES: usize = 64 * 1024;
pub const MAX_SEALED_ACTOR_BYTES: usize = 4 * 1024;
pub const MIN_STEWARDS: usize = 1;
pub const MAX_STEWARDS: usize = 4;
pub const MAX_BINDING_SLOTS: usize = 64;
pub const MAX_GRANTS_PER_BINDING: usize = 8;
pub const MAX_SUBJECT_BYTES: usize = 512;
pub const MAX_SCOPE_BYTES: usize = 2 * 1024;
pub const MAX_ISSUER_BYTES: usize = 2 * 1024;
pub const MAX_PROFILE_ID_BYTES: usize = 128;
pub const MAX_IDENTIFIER_BYTES: usize = 256;

const MAX_NAMESPACE_BYTES: usize = 50;
const MAX_ENTITY_PATH_BYTES: usize = 260;
const MAX_SUBSCRIPTION_NAME_CHARS: usize = 50;
const SUBSCRIPTION_SEGMENT: &str = "/subscriptions/";
const SUBSCRIPTION_COLLECTION_SUFFIX: &str = "/subscriptions";
const MANAGEMENT_SUFFIX: &str = "/$management";
const DEAD_LETTER_SUFFIX: &str = "/$deadletterqueue";
const PRINCIPAL_DIGEST_SCOPE: &[u8] = b"switchyard namespace policy principal digest v1\0";

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct VerifyProfileId(String);

impl VerifyProfileId {
    pub fn new(value: impl Into<String>) -> Result<Self, PolicyAdminError> {
        let value = value.into();
        validate_ascii_identifier(&value, MAX_PROFILE_ID_BYTES)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Immutable namespace, placement, root scope, and verification profile identity.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PolicyAuthority {
    cluster: String,
    group: String,
    namespace: String,
    namespace_root: ResourceScope,
    verify_profile_id: VerifyProfileId,
}

impl PolicyAuthority {
    pub fn new(
        cluster: impl Into<String>,
        group: impl Into<String>,
        namespace: impl Into<String>,
        namespace_root: ResourceScope,
        verify_profile_id: VerifyProfileId,
    ) -> Result<Self, PolicyAdminError> {
        let cluster = cluster.into();
        let group = group.into();
        let namespace = namespace.into();
        validate_ascii_identifier(&cluster, MAX_IDENTIFIER_BYTES)?;
        validate_ascii_identifier(&group, MAX_IDENTIFIER_BYTES)?;
        validate_namespace_name(&namespace)?;
        if !namespace_root.path_segments().is_empty()
            || namespace_root.canonical_uri().len() > MAX_SCOPE_BYTES
        {
            return Err(PolicyAdminError::InvalidInput);
        }
        Ok(Self {
            cluster,
            group,
            namespace,
            namespace_root,
            verify_profile_id,
        })
    }

    pub fn cluster(&self) -> &str {
        &self.cluster
    }

    pub fn group(&self) -> &str {
        &self.group
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn namespace_root(&self) -> &ResourceScope {
        &self.namespace_root
    }

    pub fn verify_profile_id(&self) -> &VerifyProfileId {
        &self.verify_profile_id
    }
}

/// Immutable verified principal tuple compared strictly by exact bytes.
/// Debug output is redacted so raw principal strings never enter diagnostics.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PrincipalTuple {
    profile_id: VerifyProfileId,
    issuer: String,
    subject: String,
}

impl fmt::Debug for PrincipalTuple {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrincipalTuple")
            .field("profile_id", &self.profile_id)
            .field("principal", &"<redacted>")
            .finish()
    }
}

impl PrincipalTuple {
    pub fn new(
        profile_id: VerifyProfileId,
        issuer: impl Into<String>,
        subject: impl Into<String>,
    ) -> Result<Self, PolicyAdminError> {
        let issuer = issuer.into();
        let subject = subject.into();
        validate_issuer_url(&issuer)?;
        validate_subject(&subject)?;
        Ok(Self {
            profile_id,
            issuer,
            subject,
        })
    }

    pub fn profile_id(&self) -> &VerifyProfileId {
        &self.profile_id
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// Exact byte comparison without case-folding or URL aliasing.
    pub fn exact_eq(&self, other: &Self) -> bool {
        self.profile_id.0.as_bytes() == other.profile_id.0.as_bytes()
            && self.issuer.as_bytes() == other.issuer.as_bytes()
            && self.subject.as_bytes() == other.subject.as_bytes()
    }

    /// Opaque, non-reversible digest for redacted policy reads.
    pub fn opaque_digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(PRINCIPAL_DIGEST_SCOPE);
        for part in [
            self.profile_id.as_str().as_bytes(),
            self.issuer.as_bytes(),
            self.subject.as_bytes(),
        ] {
            hasher.update((part.len() as u32).to_be_bytes());
            hasher.update(part);
        }
        hasher.finalize().into()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BindingId(u64);

impl BindingId {
    pub fn new(value: u64) -> Result<Self, PolicyAdminError> {
        if value == 0 {
            return Err(PolicyAdminError::InvalidInput);
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BindingEpoch(u64);

impl BindingEpoch {
    pub const INITIAL: Self = Self(1);

    pub fn new(value: u64) -> Result<Self, PolicyAdminError> {
        if value == 0 {
            return Err(PolicyAdminError::InvalidInput);
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub fn next(self) -> Result<Self, PolicyAdminError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(PolicyAdminError::CounterOverflow)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PolicyRevision(u64);

impl PolicyRevision {
    pub const INITIAL: Self = Self(1);

    pub fn new(value: u64) -> Result<Self, PolicyAdminError> {
        if value == 0 {
            return Err(PolicyAdminError::InvalidInput);
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub fn next(self) -> Result<Self, PolicyAdminError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(PolicyAdminError::CounterOverflow)
    }
}

/// Fixed V1 operational roles. `EntityManage` grants neither `Send`, `Listen`,
/// nor namespace-policy stewardship.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationalRole {
    Send,
    Listen,
    EntityManage,
}

impl OperationalRole {
    pub const fn legacy_permission(self) -> Permission {
        match self {
            Self::Send => Permission::Send,
            Self::Listen => Permission::Listen,
            Self::EntityManage => Permission::Manage,
        }
    }

    pub(super) const fn to_tag(self) -> u8 {
        match self {
            Self::Send => 1,
            Self::Listen => 2,
            Self::EntityManage => 3,
        }
    }

    pub(super) const fn from_tag(tag: u8) -> Result<Self, PolicyAdminError> {
        match tag {
            1 => Ok(Self::Send),
            2 => Ok(Self::Listen),
            3 => Ok(Self::EntityManage),
            _ => Err(PolicyAdminError::UnknownRole),
        }
    }
}

/// One validated `(canonical scope, fixed role)` operational grant.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CanonicalGrant {
    scope: ResourceScope,
    role: OperationalRole,
}

impl CanonicalGrant {
    pub fn new(
        namespace_root: &ResourceScope,
        scope: ResourceScope,
        role: OperationalRole,
    ) -> Result<Self, PolicyAdminError> {
        validate_canonical_grant_scope(namespace_root, &scope)?;
        Ok(Self { scope, role })
    }

    pub(super) fn from_decoded(
        scope: ResourceScope,
        role: OperationalRole,
    ) -> Result<Self, PolicyAdminError> {
        if scope.canonical_uri().len() > MAX_SCOPE_BYTES {
            return Err(PolicyAdminError::TooLarge);
        }
        Ok(Self { scope, role })
    }

    pub fn scope(&self) -> &ResourceScope {
        &self.scope
    }

    pub fn role(&self) -> OperationalRole {
        self.role
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum BindingKind {
    Steward,
    Operational,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum BindingState {
    Active,
    Revoked,
}

#[derive(Clone, Eq, PartialEq)]
pub struct BindingSlot {
    pub(super) id: BindingId,
    pub(super) principal: PrincipalTuple,
    pub(super) kind: BindingKind,
    pub(super) epoch: BindingEpoch,
    pub(super) state: BindingState,
    pub(super) grants: Vec<CanonicalGrant>,
}

impl fmt::Debug for BindingSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BindingSlot")
            .field("id", &self.id)
            .field("principal", &"<redacted>")
            .field("kind", &self.kind)
            .field("epoch", &self.epoch)
            .field("state", &self.state)
            .field("grants", &self.grants.len())
            .finish()
    }
}

impl BindingSlot {
    pub fn id(&self) -> BindingId {
        self.id
    }

    pub fn principal(&self) -> &PrincipalTuple {
        &self.principal
    }

    pub fn kind(&self) -> BindingKind {
        self.kind
    }

    pub fn epoch(&self) -> BindingEpoch {
        self.epoch
    }

    pub fn state(&self) -> BindingState {
        self.state
    }

    pub fn grants(&self) -> &[CanonicalGrant] {
        &self.grants
    }
}

/// Bounded canonical V1 committed namespace policy record.
#[derive(Clone, Eq, PartialEq)]
pub struct NamespacePolicyRecord {
    pub(super) authority: PolicyAuthority,
    pub(super) revision: PolicyRevision,
    pub(super) next_binding_id: u64,
    pub(super) steward_ids: Vec<BindingId>,
    pub(super) bindings: Vec<BindingSlot>,
}

impl fmt::Debug for NamespacePolicyRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NamespacePolicyRecord")
            .field("authority", &self.authority)
            .field("revision", &self.revision)
            .field("next_binding_id", &self.next_binding_id)
            .field("steward_ids", &self.steward_ids)
            .field("bindings", &self.bindings.len())
            .finish()
    }
}

impl NamespacePolicyRecord {
    pub fn authority(&self) -> &PolicyAuthority {
        &self.authority
    }

    pub fn revision(&self) -> PolicyRevision {
        self.revision
    }

    pub fn next_binding_id(&self) -> u64 {
        self.next_binding_id
    }

    pub fn steward_ids(&self) -> &[BindingId] {
        &self.steward_ids
    }

    pub fn bindings(&self) -> &[BindingSlot] {
        &self.bindings
    }

    pub fn binding_by_id(&self, id: BindingId) -> Option<&BindingSlot> {
        self.bindings
            .binary_search_by_key(&id, |slot| slot.id)
            .ok()
            .map(|idx| &self.bindings[idx])
    }

    pub fn binding_by_principal(&self, principal: &PrincipalTuple) -> Option<&BindingSlot> {
        self.bindings
            .iter()
            .find(|slot| slot.principal.exact_eq(principal))
    }

    /// Produces a bounded, redacted read view with zero raw principal strings,
    /// tokens, or verifier key material.
    pub fn redacted_view(&self) -> Result<RedactedPolicyView, PolicyAdminError> {
        let view = RedactedPolicyView {
            cluster: self.authority.cluster.clone(),
            group: self.authority.group.clone(),
            namespace: self.authority.namespace.clone(),
            namespace_root: self.authority.namespace_root.canonical_uri(),
            verify_profile_id: self.authority.verify_profile_id.as_str().to_owned(),
            revision: self.revision.get(),
            steward_ids: self.steward_ids.iter().map(|id| id.get()).collect(),
            bindings: self
                .bindings
                .iter()
                .map(|slot| RedactedBindingView {
                    binding_id: slot.id.get(),
                    principal_digest: slot.principal.opaque_digest(),
                    is_steward: slot.kind == BindingKind::Steward,
                    epoch: slot.epoch.get(),
                    active: slot.state == BindingState::Active,
                    grants: slot
                        .grants
                        .iter()
                        .map(|grant| RedactedGrantView {
                            scope: grant.scope.canonical_uri(),
                            role: grant.role,
                        })
                        .collect(),
                })
                .collect(),
        };
        if view.encoded_len()? > MAX_REPLY_BYTES {
            return Err(PolicyAdminError::TooLarge);
        }
        Ok(view)
    }

    pub(super) fn validate(&self) -> Result<(), PolicyAdminError> {
        if self.steward_ids.len() < MIN_STEWARDS || self.steward_ids.len() > MAX_STEWARDS {
            return Err(PolicyAdminError::InvalidInput);
        }
        if self.bindings.len() < self.steward_ids.len() {
            return Err(PolicyAdminError::InvalidInput);
        }
        if self.bindings.len() > MAX_BINDING_SLOTS {
            return Err(PolicyAdminError::SlotLimitExceeded);
        }
        for pair in self.steward_ids.windows(2) {
            if pair[0] >= pair[1] {
                return Err(PolicyAdminError::InvalidInput);
            }
        }
        let steward_set: BTreeSet<BindingId> = self.steward_ids.iter().copied().collect();
        let mut seen_principals: Vec<&PrincipalTuple> = Vec::with_capacity(self.bindings.len());
        let mut counted_stewards = 0usize;
        for (idx, slot) in self.bindings.iter().enumerate() {
            if idx > 0 && self.bindings[idx - 1].id >= slot.id {
                return Err(PolicyAdminError::InvalidInput);
            }
            if slot.id.get() >= self.next_binding_id {
                return Err(PolicyAdminError::InvalidInput);
            }
            if slot.principal.profile_id != self.authority.verify_profile_id {
                return Err(PolicyAdminError::AuthorityMismatch);
            }
            if seen_principals
                .iter()
                .any(|existing| existing.exact_eq(&slot.principal))
            {
                return Err(PolicyAdminError::DuplicatePrincipal);
            }
            seen_principals.push(&slot.principal);

            match slot.kind {
                BindingKind::Steward => {
                    if !steward_set.contains(&slot.id)
                        || slot.state != BindingState::Active
                        || slot.epoch != BindingEpoch::INITIAL
                        || !slot.grants.is_empty()
                    {
                        return Err(PolicyAdminError::InvalidInput);
                    }
                    counted_stewards += 1;
                }
                BindingKind::Operational => {
                    if steward_set.contains(&slot.id) {
                        return Err(PolicyAdminError::InvalidInput);
                    }
                    match slot.state {
                        BindingState::Revoked => {
                            if !slot.grants.is_empty() {
                                return Err(PolicyAdminError::InvalidInput);
                            }
                        }
                        BindingState::Active => {
                            validate_grants(&self.authority.namespace_root, &slot.grants)?;
                        }
                    }
                }
            }
        }
        if counted_stewards != self.steward_ids.len() {
            return Err(PolicyAdminError::InvalidInput);
        }
        Ok(())
    }
}

/// Redacted policy metadata returned by `GetPolicy`.
/// Contains opaque IDs and principal digests only; zero raw principal strings,
/// tokens, or verifier keys.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RedactedPolicyView {
    pub cluster: String,
    pub group: String,
    pub namespace: String,
    pub namespace_root: String,
    pub verify_profile_id: String,
    pub revision: u64,
    pub steward_ids: Vec<u64>,
    pub bindings: Vec<RedactedBindingView>,
}

impl RedactedPolicyView {
    pub fn encoded_len(&self) -> Result<usize, PolicyAdminError> {
        let mut total = 64usize;
        for text in [
            self.cluster.as_str(),
            self.group.as_str(),
            self.namespace.as_str(),
            self.namespace_root.as_str(),
            self.verify_profile_id.as_str(),
        ] {
            total = total
                .checked_add(4 + text.len())
                .ok_or(PolicyAdminError::TooLarge)?;
        }
        total = total
            .checked_add(self.steward_ids.len().saturating_mul(8))
            .ok_or(PolicyAdminError::TooLarge)?;
        for binding in &self.bindings {
            total = total
                .checked_add(8 + 32 + 1 + 8 + 1 + 4)
                .ok_or(PolicyAdminError::TooLarge)?;
            for grant in &binding.grants {
                total = total
                    .checked_add(4 + grant.scope.len() + 1)
                    .ok_or(PolicyAdminError::TooLarge)?;
            }
        }
        Ok(total)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RedactedBindingView {
    pub binding_id: u64,
    pub principal_digest: [u8; 32],
    pub is_steward: bool,
    pub epoch: u64,
    pub active: bool,
    pub grants: Vec<RedactedGrantView>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RedactedGrantView {
    pub scope: String,
    pub role: OperationalRole,
}

/// Opaque verified identity evidence produced by `VerifyProfile` over admitted
/// TLS (or rehydrated strictly inside authenticated internal forwarding / V16
/// committed replay). Carries NO bearer token, key, or certificate bytes.
#[derive(Clone, Eq, PartialEq)]
pub struct SealedActor {
    pub(super) principal: PrincipalTuple,
    pub(super) envelope_scope: ResourceScope,
    pub(super) envelope_permissions: PermissionSet,
    pub(super) valid_from_epoch_seconds: u64,
    pub(super) expires_at_epoch_seconds: u64,
    pub(super) pinned_binding: Option<(BindingId, BindingEpoch)>,
}

impl fmt::Debug for SealedActor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SealedActor")
            .field("principal", &"<redacted>")
            .field("valid_from_epoch_seconds", &self.valid_from_epoch_seconds)
            .field("expires_at_epoch_seconds", &self.expires_at_epoch_seconds)
            .field("pinned_binding", &self.pinned_binding)
            .finish()
    }
}

impl SealedActor {
    pub fn principal(&self) -> &PrincipalTuple {
        &self.principal
    }

    pub fn envelope_scope(&self) -> &ResourceScope {
        &self.envelope_scope
    }

    pub fn envelope_permissions(&self) -> PermissionSet {
        self.envelope_permissions
    }

    pub fn valid_from_epoch_seconds(&self) -> u64 {
        self.valid_from_epoch_seconds
    }

    pub fn expires_at_epoch_seconds(&self) -> u64 {
        self.expires_at_epoch_seconds
    }

    pub fn pinned_binding(&self) -> Option<(BindingId, BindingEpoch)> {
        self.pinned_binding
    }

    /// Narrows this actor to one retained `(binding_id, binding_epoch)` fence.
    /// Can only restrict authorization, never widen identity, scope, or expiry.
    pub fn with_pinned_binding(&self, id: BindingId, epoch: BindingEpoch) -> Self {
        let mut narrowed = self.clone();
        narrowed.pinned_binding = Some((id, epoch));
        narrowed
    }

    /// Evaluates credential validity against trusted owner time in milliseconds.
    pub fn is_valid_at_millis(&self, owner_time_millis: u64) -> bool {
        let now_seconds = owner_time_millis / 1000;
        self.valid_from_epoch_seconds <= now_seconds && now_seconds < self.expires_at_epoch_seconds
    }

    /// Legacy namespace-root Manage prerequisite for committed stewards.
    pub fn has_legacy_root_manage(&self, namespace_root: &ResourceScope) -> bool {
        &self.envelope_scope == namespace_root
            && self.envelope_permissions.allows(Permission::Manage)
    }
}

/// Successful operational authorization result from committed policy evaluation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthorizedBinding {
    pub binding_id: BindingId,
    pub binding_epoch: BindingEpoch,
    pub policy_revision: PolicyRevision,
}

/// Immutable offline JWT verification profile pinned to one namespace root.
#[derive(Clone)]
pub struct VerifyProfile {
    id: VerifyProfileId,
    jwt_policy: JwtPolicy,
    namespace_root: ResourceScope,
}

impl fmt::Debug for VerifyProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifyProfile")
            .field("id", &self.id)
            .field("namespace_root", &self.namespace_root)
            .finish_non_exhaustive()
    }
}

impl VerifyProfile {
    pub fn new(
        id: VerifyProfileId,
        jwt_policy: JwtPolicy,
        namespace_root: ResourceScope,
    ) -> Result<Self, PolicyAdminError> {
        if !namespace_root.path_segments().is_empty()
            || namespace_root.canonical_uri().len() > MAX_SCOPE_BYTES
        {
            return Err(PolicyAdminError::InvalidInput);
        }
        validate_issuer_url(jwt_policy.issuer())?;
        Ok(Self {
            id,
            jwt_policy,
            namespace_root,
        })
    }

    pub fn id(&self) -> &VerifyProfileId {
        &self.id
    }

    pub fn issuer(&self) -> &str {
        self.jwt_policy.issuer()
    }

    pub fn audience(&self) -> &str {
        self.jwt_policy.audience()
    }

    pub fn namespace_root(&self) -> &ResourceScope {
        &self.namespace_root
    }

    pub fn jwt_policy(&self) -> &JwtPolicy {
        &self.jwt_policy
    }

    /// Builds a principal tuple for an identity configured in this profile.
    pub fn principal_for_subject(&self, subject: &str) -> Result<PrincipalTuple, PolicyAdminError> {
        let tuple = PrincipalTuple::new(self.id.clone(), self.jwt_policy.issuer(), subject)?;
        if !self.contains_principal(&tuple) {
            return Err(PolicyAdminError::ProfileMismatch);
        }
        Ok(tuple)
    }

    /// Checks whether `principal` belongs to this immutable verification profile
    /// and has a locally configured subject binding inside `namespace_root`.
    pub fn contains_principal(&self, principal: &PrincipalTuple) -> bool {
        if principal.profile_id != self.id
            || principal.issuer.as_bytes() != self.jwt_policy.issuer().as_bytes()
        {
            return false;
        }
        self.jwt_policy
            .configured_binding(principal.subject())
            .is_some_and(|(scope, _)| self.namespace_root.contains(scope))
    }

    /// Verifies a raw JWT using the unchanged offline `JwtPolicy` verifier and
    /// mints opaque `SealedActor` evidence carrying no bearer token or key bytes.
    pub fn authenticate_jwt(
        &self,
        token: &str,
        now_epoch_seconds: u64,
    ) -> Result<SealedActor, JwtError> {
        let grant = self.jwt_policy.validate_for_namespace(
            token,
            &self.namespace_root,
            now_epoch_seconds,
        )?;
        self.seal_verified_grant(&grant)
            .map_err(|_| JwtError::InvalidClaims)
    }

    /// Converts an already-verified JWT `AccessGrant` from this profile into
    /// opaque `SealedActor` evidence. Refuses SAS grants and foreign issuers.
    pub fn seal_verified_grant(
        &self,
        grant: &AccessGrant,
    ) -> Result<SealedActor, PolicyAdminError> {
        let issuer = grant
            .jwt_issuer()
            .ok_or(PolicyAdminError::Unauthenticated)?;
        if issuer.as_bytes() != self.jwt_policy.issuer().as_bytes() {
            return Err(PolicyAdminError::ProfileMismatch);
        }
        if !self.namespace_root.contains(grant.scope()) {
            return Err(PolicyAdminError::Denied);
        }
        let principal = PrincipalTuple::new(self.id.clone(), issuer, grant.subject())?;
        if !self.contains_principal(&principal) {
            return Err(PolicyAdminError::ProfileMismatch);
        }
        if grant.valid_from_epoch_seconds() >= grant.expires_at_epoch_seconds() {
            return Err(PolicyAdminError::CredentialExpired);
        }
        Ok(SealedActor {
            principal,
            envelope_scope: grant.scope().clone(),
            envelope_permissions: grant.permissions(),
            valid_from_epoch_seconds: grant.valid_from_epoch_seconds(),
            expires_at_epoch_seconds: grant.expires_at_epoch_seconds(),
            pinned_binding: None,
        })
    }
}

pub(super) fn validate_grants(
    namespace_root: &ResourceScope,
    grants: &[CanonicalGrant],
) -> Result<(), PolicyAdminError> {
    if grants.is_empty() {
        return Err(PolicyAdminError::InvalidInput);
    }
    if grants.len() > MAX_GRANTS_PER_BINDING {
        return Err(PolicyAdminError::GrantLimitExceeded);
    }
    for (idx, grant) in grants.iter().enumerate() {
        validate_canonical_grant_scope(namespace_root, &grant.scope)?;
        if idx > 0 && grants[idx - 1] >= *grant {
            return Err(PolicyAdminError::InvalidInput);
        }
    }
    Ok(())
}

pub(super) fn canonicalize_grants(
    namespace_root: &ResourceScope,
    mut grants: Vec<CanonicalGrant>,
) -> Result<Vec<CanonicalGrant>, PolicyAdminError> {
    if grants.is_empty() {
        return Err(PolicyAdminError::InvalidInput);
    }
    if grants.len() > MAX_GRANTS_PER_BINDING {
        return Err(PolicyAdminError::GrantLimitExceeded);
    }
    for grant in &grants {
        validate_canonical_grant_scope(namespace_root, &grant.scope)?;
    }
    grants.sort();
    for pair in grants.windows(2) {
        if pair[0] == pair[1] {
            return Err(PolicyAdminError::InvalidInput);
        }
    }
    Ok(grants)
}

pub(super) fn validate_canonical_grant_scope(
    namespace_root: &ResourceScope,
    scope: &ResourceScope,
) -> Result<(), PolicyAdminError> {
    if !namespace_root.path_segments().is_empty() {
        return Err(PolicyAdminError::InvalidInput);
    }
    if !namespace_root.contains(scope) {
        return Err(PolicyAdminError::AuthorityMismatch);
    }
    let uri = scope.canonical_uri();
    if uri.len() > MAX_SCOPE_BYTES {
        return Err(PolicyAdminError::TooLarge);
    }
    let segments = scope.path_segments();
    if segments.is_empty() {
        return Ok(());
    }
    for segment in segments {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('/')
            || segment.chars().any(char::is_control)
            || segment.bytes().any(|b| b.is_ascii_uppercase())
        {
            return Err(PolicyAdminError::InvalidInput);
        }
    }
    let joined = segments.join("/");
    if joined == "$management"
        || joined.ends_with(MANAGEMENT_SUFFIX)
        || joined == "$deadletterqueue"
        || joined.ends_with(DEAD_LETTER_SUFFIX)
        || joined == "subscriptions"
        || joined.ends_with(SUBSCRIPTION_COLLECTION_SUFFIX)
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    if let Some((topic, subscription)) = joined.split_once(SUBSCRIPTION_SEGMENT) {
        if topic.is_empty()
            || topic.len() > MAX_ENTITY_PATH_BYTES
            || topic.contains(SUBSCRIPTION_SEGMENT)
            || topic.ends_with(SUBSCRIPTION_COLLECTION_SUFFIX)
            || topic.ends_with(MANAGEMENT_SUFFIX)
            || topic.ends_with(DEAD_LETTER_SUFFIX)
        {
            return Err(PolicyAdminError::InvalidInput);
        }
        validate_subscription_segment(subscription)?;
    } else if joined.len() > MAX_ENTITY_PATH_BYTES {
        return Err(PolicyAdminError::InvalidInput);
    }
    Ok(())
}

fn validate_subscription_segment(value: &str) -> Result<(), PolicyAdminError> {
    if value.is_empty()
        || value.contains('/')
        || value.chars().count() > MAX_SUBSCRIPTION_NAME_CHARS
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    let first = value.chars().next().ok_or(PolicyAdminError::InvalidInput)?;
    let last = value
        .chars()
        .next_back()
        .ok_or(PolicyAdminError::InvalidInput)?;
    if !first.is_ascii_alphanumeric()
        || !last.is_ascii_alphanumeric()
        || !value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '-' | '_'))
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    Ok(())
}

pub(super) fn validate_namespace_name(value: &str) -> Result<(), PolicyAdminError> {
    if value.is_empty()
        || value.len() > MAX_NAMESPACE_BYTES
        || value.chars().any(char::is_control)
        || value.bytes().any(|b| b.is_ascii_uppercase())
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    Ok(())
}

pub(super) fn validate_ascii_identifier(
    value: &str,
    max_bytes: usize,
) -> Result<(), PolicyAdminError> {
    if value.is_empty()
        || value.len() > max_bytes
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    Ok(())
}

pub(super) fn validate_issuer_url(issuer: &str) -> Result<(), PolicyAdminError> {
    if issuer.is_empty() || issuer.len() > MAX_ISSUER_BYTES || issuer.chars().any(char::is_control)
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    let url = Url::parse(issuer).map_err(|_| PolicyAdminError::InvalidInput)?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    Ok(())
}

pub(super) fn validate_subject(subject: &str) -> Result<(), PolicyAdminError> {
    if subject.is_empty()
        || subject.len() > MAX_SUBJECT_BYTES
        || subject.chars().any(char::is_control)
    {
        return Err(PolicyAdminError::InvalidInput);
    }
    Ok(())
}
