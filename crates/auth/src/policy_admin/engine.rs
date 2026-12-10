use serde::{Deserialize, Serialize};

use crate::ResourceScope;

use super::{
    AuthorizedBinding, BindingEpoch, BindingId, BindingKind, BindingSlot, BindingState,
    CanonicalGrant, MAX_BINDING_SLOTS, MAX_RECORD_BYTES, MAX_STEWARDS, MIN_STEWARDS,
    NamespacePolicyRecord, OperationalRole, PolicyAdminError, PolicyAuthority, PolicyRevision,
    PrincipalTuple, SealedActor, VerifyProfile,
    model::{canonicalize_grants, validate_canonical_grant_scope},
};

/// Steward policy-administration mutations requiring exact `expected_revision`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StewardCommand {
    EnrollBinding {
        expected_revision: PolicyRevision,
        principal: PrincipalTuple,
        grants: Vec<CanonicalGrant>,
    },
    ReplaceGrants {
        expected_revision: PolicyRevision,
        binding_id: BindingId,
        grants: Vec<CanonicalGrant>,
    },
    RevokeBinding {
        expected_revision: PolicyRevision,
        binding_id: BindingId,
    },
    RegrantBinding {
        expected_revision: PolicyRevision,
        binding_id: BindingId,
        grants: Vec<CanonicalGrant>,
    },
}

impl StewardCommand {
    pub fn expected_revision(&self) -> PolicyRevision {
        match self {
            Self::EnrollBinding {
                expected_revision, ..
            }
            | Self::ReplaceGrants {
                expected_revision, ..
            }
            | Self::RevokeBinding {
                expected_revision, ..
            }
            | Self::RegrantBinding {
                expected_revision, ..
            } => *expected_revision,
        }
    }
}

/// Deterministic namespace-policy mutation payload carried by V16 proposals.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PolicyMutation {
    Bootstrap {
        authority: PolicyAuthority,
        stewards: Vec<PrincipalTuple>,
    },
    Steward {
        actor: SealedActor,
        command: StewardCommand,
    },
}

/// Bounded acknowledgement metadata returned after an applied policy mutation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PolicyMutationReceipt {
    pub revision: PolicyRevision,
    pub binding_id: Option<BindingId>,
    pub binding_epoch: Option<BindingEpoch>,
}

/// Evaluates whether `actor` is an active enrolled steward at `owner_time_millis`
/// holding the legacy namespace-root Manage credential prerequisite.
pub fn authorize_steward(
    expected_authority: &PolicyAuthority,
    record: &NamespacePolicyRecord,
    actor: &SealedActor,
    owner_time_millis: u64,
) -> Result<BindingId, PolicyAdminError> {
    if record.authority() != expected_authority {
        return Err(PolicyAdminError::AuthorityMismatch);
    }
    if !actor.is_valid_at_millis(owner_time_millis) {
        return Err(PolicyAdminError::CredentialExpired);
    }
    if actor.principal().profile_id() != expected_authority.verify_profile_id() {
        return Err(PolicyAdminError::Denied);
    }
    if !actor.has_legacy_root_manage(expected_authority.namespace_root()) {
        return Err(PolicyAdminError::Denied);
    }
    let Some(slot) = record.binding_by_principal(actor.principal()) else {
        return Err(PolicyAdminError::Denied);
    };
    if slot.kind() != BindingKind::Steward
        || slot.state() != BindingState::Active
        || !record.steward_ids().contains(&slot.id())
    {
        return Err(PolicyAdminError::Denied);
    }
    if let Some((pinned_id, pinned_epoch)) = actor.pinned_binding()
        && (slot.id() != pinned_id || slot.epoch() != pinned_epoch)
    {
        return Err(PolicyAdminError::BindingEpochMismatch);
    }
    Ok(slot.id())
}

/// Evaluates operational authorization as the strict intersection of:
/// 1. Credential validity at trusted `owner_time_millis`
/// 2. Immutable namespace authority and scope containment
/// 3. Legacy verified JWT credential envelope upper bound
/// 4. Active committed operational binding, matching pinned epoch (if any), and
///    exact fixed `OperationalRole` grant covering `required_scope`.
pub fn authorize_operational(
    expected_authority: &PolicyAuthority,
    record: &NamespacePolicyRecord,
    actor: &SealedActor,
    required_scope: &ResourceScope,
    required_role: OperationalRole,
    owner_time_millis: u64,
) -> Result<AuthorizedBinding, PolicyAdminError> {
    if record.authority() != expected_authority {
        return Err(PolicyAdminError::AuthorityMismatch);
    }
    if !actor.is_valid_at_millis(owner_time_millis) {
        return Err(PolicyAdminError::CredentialExpired);
    }
    if actor.principal().profile_id() != expected_authority.verify_profile_id() {
        return Err(PolicyAdminError::Denied);
    }
    if !expected_authority.namespace_root().contains(required_scope) {
        return Err(PolicyAdminError::Denied);
    }
    if !actor.envelope_scope().contains(required_scope)
        || !actor
            .envelope_permissions()
            .allows(required_role.legacy_permission())
    {
        return Err(PolicyAdminError::Denied);
    }
    let Some(slot) = record.binding_by_principal(actor.principal()) else {
        return Err(PolicyAdminError::Denied);
    };
    if slot.kind() != BindingKind::Operational {
        return Err(PolicyAdminError::Denied);
    }
    if let Some((pinned_id, pinned_epoch)) = actor.pinned_binding()
        && (slot.id() != pinned_id || slot.epoch() != pinned_epoch)
    {
        return Err(PolicyAdminError::BindingEpochMismatch);
    }
    if slot.state() != BindingState::Active {
        return Err(PolicyAdminError::Denied);
    }
    let granted = slot
        .grants()
        .iter()
        .any(|grant| grant.role() == required_role && grant.scope().contains(required_scope));
    if !granted {
        return Err(PolicyAdminError::Denied);
    }
    Ok(AuthorizedBinding {
        binding_id: slot.id(),
        binding_epoch: slot.epoch(),
        policy_revision: record.revision(),
    })
}

/// Evaluates operational authorization when any role in `roles` suffices (for
/// example, entity generation binding before a role-checked mutation).
pub fn authorize_operational_any(
    expected_authority: &PolicyAuthority,
    record: &NamespacePolicyRecord,
    actor: &SealedActor,
    required_scope: &ResourceScope,
    roles: &[OperationalRole],
    owner_time_millis: u64,
) -> Result<AuthorizedBinding, PolicyAdminError> {
    if roles.is_empty() {
        return Err(PolicyAdminError::Denied);
    }
    let mut last_error = PolicyAdminError::Denied;
    for &role in roles {
        match authorize_operational(
            expected_authority,
            record,
            actor,
            required_scope,
            role,
            owner_time_millis,
        ) {
            Ok(binding) => return Ok(binding),
            Err(
                error @ (PolicyAdminError::AuthorityMismatch
                | PolicyAdminError::CredentialExpired
                | PolicyAdminError::BindingEpochMismatch),
            ) => return Err(error),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

/// Deterministically applies a bootstrap or steward policy mutation.
///
/// Authorization always runs before revision or target checks so failed
/// authorization discloses neither current revision nor binding existence.
pub fn apply_policy_mutation(
    expected_authority: &PolicyAuthority,
    configured_profile: &VerifyProfile,
    current: Option<&NamespacePolicyRecord>,
    mutation: &PolicyMutation,
    owner_time_millis: u64,
) -> Result<(NamespacePolicyRecord, PolicyMutationReceipt), PolicyAdminError> {
    if configured_profile.id() != expected_authority.verify_profile_id()
        || configured_profile.namespace_root() != expected_authority.namespace_root()
    {
        return Err(PolicyAdminError::AuthorityMismatch);
    }

    match mutation {
        PolicyMutation::Bootstrap {
            authority,
            stewards,
        } => {
            if current.is_some() {
                return Err(PolicyAdminError::AlreadyBootstrapped);
            }
            if authority != expected_authority {
                return Err(PolicyAdminError::AuthorityMismatch);
            }
            if stewards.len() < MIN_STEWARDS || stewards.len() > MAX_STEWARDS {
                return Err(PolicyAdminError::InvalidInput);
            }
            let mut steward_ids = Vec::with_capacity(stewards.len());
            let mut bindings = Vec::with_capacity(stewards.len());
            for (offset, principal) in stewards.iter().enumerate() {
                if !configured_profile.contains_principal(principal) {
                    return Err(PolicyAdminError::ProfileMismatch);
                }
                if bindings
                    .iter()
                    .any(|slot: &BindingSlot| slot.principal.exact_eq(principal))
                {
                    return Err(PolicyAdminError::DuplicatePrincipal);
                }
                let id = BindingId::new((offset as u64) + 1)?;
                steward_ids.push(id);
                bindings.push(BindingSlot {
                    id,
                    principal: principal.clone(),
                    kind: BindingKind::Steward,
                    epoch: BindingEpoch::INITIAL,
                    state: BindingState::Active,
                    grants: Vec::new(),
                });
            }
            let next_binding_id = (stewards.len() as u64)
                .checked_add(1)
                .ok_or(PolicyAdminError::CounterOverflow)?;
            let record = NamespacePolicyRecord {
                authority: authority.clone(),
                revision: PolicyRevision::INITIAL,
                next_binding_id,
                steward_ids,
                bindings,
            };
            record.validate()?;
            if record.encode()?.len() > MAX_RECORD_BYTES {
                return Err(PolicyAdminError::TooLarge);
            }
            let _ = record.redacted_view()?;
            Ok((
                record,
                PolicyMutationReceipt {
                    revision: PolicyRevision::INITIAL,
                    binding_id: None,
                    binding_epoch: None,
                },
            ))
        }
        PolicyMutation::Steward { actor, command } => {
            let current = current.ok_or(PolicyAdminError::PolicyUnavailable)?;
            // 1. Authorize steward FIRST — never disclose revision or target existence on failure.
            authorize_steward(expected_authority, current, actor, owner_time_millis)?;

            // 2. Enforce exact optimistic concurrency revision.
            if command.expected_revision() != current.revision() {
                return Err(PolicyAdminError::StaleRevision);
            }

            let mut next = current.clone();
            let (binding_id, binding_epoch) = match command {
                StewardCommand::EnrollBinding {
                    principal, grants, ..
                } => {
                    if next.binding_by_principal(principal).is_some() {
                        return Err(PolicyAdminError::DuplicatePrincipal);
                    }
                    if next.bindings.len() >= MAX_BINDING_SLOTS {
                        return Err(PolicyAdminError::SlotLimitExceeded);
                    }
                    if !configured_profile.contains_principal(principal) {
                        return Err(PolicyAdminError::ProfileMismatch);
                    }
                    let grants =
                        canonicalize_grants(expected_authority.namespace_root(), grants.clone())?;
                    for grant in &grants {
                        validate_canonical_grant_scope(
                            expected_authority.namespace_root(),
                            grant.scope(),
                        )?;
                    }
                    let id = BindingId::new(next.next_binding_id)?;
                    next.next_binding_id = next
                        .next_binding_id
                        .checked_add(1)
                        .ok_or(PolicyAdminError::CounterOverflow)?;
                    next.bindings.push(BindingSlot {
                        id,
                        principal: principal.clone(),
                        kind: BindingKind::Operational,
                        epoch: BindingEpoch::INITIAL,
                        state: BindingState::Active,
                        grants,
                    });
                    (id, BindingEpoch::INITIAL)
                }
                StewardCommand::ReplaceGrants {
                    binding_id, grants, ..
                } => {
                    let grants =
                        canonicalize_grants(expected_authority.namespace_root(), grants.clone())?;
                    let slot = find_slot_mut(&mut next, *binding_id)?;
                    if slot.kind == BindingKind::Steward {
                        return Err(PolicyAdminError::StewardImmutable);
                    }
                    if slot.state == BindingState::Revoked {
                        return Err(PolicyAdminError::BindingRevoked);
                    }
                    slot.epoch = slot.epoch.next()?;
                    slot.grants = grants;
                    (slot.id, slot.epoch)
                }
                StewardCommand::RevokeBinding { binding_id, .. } => {
                    let slot = find_slot_mut(&mut next, *binding_id)?;
                    if slot.kind == BindingKind::Steward {
                        return Err(PolicyAdminError::StewardImmutable);
                    }
                    if slot.state == BindingState::Revoked {
                        return Err(PolicyAdminError::BindingRevoked);
                    }
                    slot.state = BindingState::Revoked;
                    slot.grants.clear();
                    slot.epoch = slot.epoch.next()?;
                    (slot.id, slot.epoch)
                }
                StewardCommand::RegrantBinding {
                    binding_id, grants, ..
                } => {
                    let grants =
                        canonicalize_grants(expected_authority.namespace_root(), grants.clone())?;
                    let slot = find_slot_mut(&mut next, *binding_id)?;
                    if slot.kind == BindingKind::Steward {
                        return Err(PolicyAdminError::StewardImmutable);
                    }
                    if slot.state == BindingState::Active {
                        return Err(PolicyAdminError::BindingAlreadyActive);
                    }
                    if !configured_profile.contains_principal(&slot.principal) {
                        return Err(PolicyAdminError::ProfileMismatch);
                    }
                    slot.state = BindingState::Active;
                    slot.grants = grants;
                    slot.epoch = slot.epoch.next()?;
                    (slot.id, slot.epoch)
                }
            };

            next.revision = next.revision.next()?;
            next.validate()?;
            if next.encode()?.len() > MAX_RECORD_BYTES {
                return Err(PolicyAdminError::TooLarge);
            }
            let _ = next.redacted_view()?;
            Ok((
                next.clone(),
                PolicyMutationReceipt {
                    revision: next.revision,
                    binding_id: Some(binding_id),
                    binding_epoch: Some(binding_epoch),
                },
            ))
        }
    }
}

fn find_slot_mut(
    record: &mut NamespacePolicyRecord,
    id: BindingId,
) -> Result<&mut BindingSlot, PolicyAdminError> {
    let index = record
        .bindings
        .binary_search_by_key(&id, |slot| slot.id)
        .map_err(|_| PolicyAdminError::BindingNotFound)?;
    Ok(&mut record.bindings[index])
}
