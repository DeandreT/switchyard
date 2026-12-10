use std::sync::{Arc, RwLock};

use auth::{
    ResourceScope,
    policy_admin::{
        NamespacePolicyRecord, OperationalRole, PolicyAdminError, PolicyAuthority, PolicyMutation,
        PolicyMutationReceipt, RedactedPolicyView, SealedActor, VerifyProfile,
        apply_policy_mutation, authorize_operational, authorize_operational_any, authorize_steward,
    },
};
use domain::{
    Command, CommandKind, EntityPath, IndexedApplyOutcome, ManagedCommandGate, ManagedPolicyWrite,
    Timestamp,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::consensus::{ConsensusIdentity, driver::primary::ReadQuery};

/// Opt-in managed namespace policy profile pinned to one immutable consensus
/// placement and offline JWT verification profile.
///
/// The passive `observed` cache and watch channel exist ONLY to wake local
/// retained-connection retirement promptly after a committed apply. All
/// authoritative reads, admission checks, and deterministic indexed applies
/// read directly from the owner's `StateStore` (`TAG_NAMESPACE_POLICY`).
#[derive(Clone)]
pub struct ManagedPolicyProfile {
    authority: PolicyAuthority,
    verify_profile: VerifyProfile,
    change_tx: Arc<watch::Sender<u64>>,
    observed: Arc<RwLock<Option<Arc<NamespacePolicyRecord>>>>,
}

impl std::fmt::Debug for ManagedPolicyProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedPolicyProfile")
            .field("authority", &self.authority)
            .finish_non_exhaustive()
    }
}

impl ManagedPolicyProfile {
    pub fn new(
        identity: &ConsensusIdentity,
        verify_profile: VerifyProfile,
    ) -> Result<Self, PolicyAdminError> {
        let authority = PolicyAuthority::new(
            identity.cluster(),
            identity.group(),
            identity.namespace().as_str(),
            verify_profile.namespace_root().clone(),
            verify_profile.id().clone(),
        )?;
        let (change_tx, _) = watch::channel(0u64);
        Ok(Self {
            authority,
            verify_profile,
            change_tx: Arc::new(change_tx),
            observed: Arc::new(RwLock::new(None)),
        })
    }

    pub fn authority(&self) -> &PolicyAuthority {
        &self.authority
    }

    pub fn verify_profile(&self) -> &VerifyProfile {
        &self.verify_profile
    }

    /// Passive notification receiver advancing on committed policy revisions.
    /// Conveys no authority; used solely to retire revoked links/streams promptly.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.change_tx.subscribe()
    }

    /// Passive snapshot of the latest committed policy applied by this owner.
    /// Never used as authoritative state by the primary owner.
    pub fn latest_observed(&self) -> Option<Arc<NamespacePolicyRecord>> {
        self.observed.read().expect("managed policy cache").clone()
    }

    pub(super) fn observe_committed(&self, record: Arc<NamespacePolicyRecord>) {
        let revision = record.revision().get();
        *self.observed.write().expect("managed policy cache") = Some(record);
        let _ = self.change_tx.send(revision);
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PolicyMutationResult {
    pub term: u64,
    pub raft_index: u64,
    pub application_ordinal: u64,
    pub outcome: PolicyMutationOutcome,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PolicyMutationOutcome {
    Applied(PolicyMutationReceipt),
    Refused(PolicyAdminError),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AuthorizedMutationResult {
    pub term: u64,
    pub raft_index: u64,
    pub application_ordinal: u64,
    pub outcome: AuthorizedMutationOutcome,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum AuthorizedMutationOutcome {
    Applied(IndexedApplyOutcome),
    PolicyRefused(PolicyAdminError),
}

pub(crate) enum CommandRequirement {
    Operational {
        scope: ResourceScope,
        role: OperationalRole,
    },
    Maintenance,
}

pub(crate) enum ReadRequirement {
    StewardPolicy,
    OperationalAny {
        scope: ResourceScope,
        roles: &'static [OperationalRole],
    },
    Operational {
        scope: ResourceScope,
        role: OperationalRole,
    },
    Maintenance,
}

fn entity_scope(
    namespace_root: &ResourceScope,
    entity: &EntityPath,
) -> Result<ResourceScope, PolicyAdminError> {
    let scope = ResourceScope::entity(namespace_root.host(), entity.as_str())
        .map_err(|_| PolicyAdminError::InvalidInput)?;
    if !namespace_root.contains(&scope) {
        return Err(PolicyAdminError::AuthorityMismatch);
    }
    Ok(scope)
}

/// Derives required scope and fixed operational role strictly from the typed
/// broker command and canonical target, never from sender-supplied permissions.
pub(crate) fn derive_command_requirement(
    namespace_root: &ResourceScope,
    command: &Command,
) -> Result<CommandRequirement, PolicyAdminError> {
    use CommandKind as C;
    use OperationalRole as R;

    match &command.kind {
        C::Send { .. }
        | C::SendBatch { .. }
        | C::SendContent { .. }
        | C::SendContentBatch { .. }
        | C::PublishSessionContent { .. }
        | C::CancelScheduled { .. } => Ok(CommandRequirement::Operational {
            scope: entity_scope(namespace_root, &command.entity)?,
            role: R::Send,
        }),

        C::Receive { .. }
        | C::ReceiveDeferred { .. }
        | C::ReceiveUnderSessionLock { .. }
        | C::Peek { .. }
        | C::Complete { .. }
        | C::Abandon { .. }
        | C::AbandonWithPatch { .. }
        | C::Defer { .. }
        | C::DeferWithPatch { .. }
        | C::DeadLetter { .. }
        | C::DeadLetterWithPatch { .. }
        | C::RenewLock { .. }
        | C::AcceptSession { .. }
        | C::ReleaseSession { .. }
        | C::RenewSessionLock { .. }
        | C::SetSessionState { .. }
        | C::GetSessionState { .. } => Ok(CommandRequirement::Operational {
            scope: entity_scope(namespace_root, &command.entity)?,
            role: R::Listen,
        }),

        C::SessionDelivery(delivery) => match delivery.operation() {
            C::Complete { .. }
            | C::Abandon { .. }
            | C::AbandonWithPatch { .. }
            | C::Defer { .. }
            | C::DeferWithPatch { .. }
            | C::DeadLetter { .. }
            | C::DeadLetterWithPatch { .. }
            | C::RenewLock { .. } => Ok(CommandRequirement::Operational {
                scope: entity_scope(namespace_root, &command.entity)?,
                role: R::Listen,
            }),
            _ => Err(PolicyAdminError::UnsupportedOperation),
        },

        C::CreateQueue { .. }
        | C::UpdateQueue { .. }
        | C::CreateTopic { .. }
        | C::UpdateTopic { .. }
        | C::CreateRule { .. }
        | C::CreateRuleWithAction { .. }
        | C::DeleteRule { .. }
        | C::ListRules { .. } => Ok(CommandRequirement::Operational {
            scope: entity_scope(namespace_root, &command.entity)?,
            role: R::EntityManage,
        }),

        C::CreateSubscription { name, .. } | C::UpdateSubscription { name, .. } => {
            let subscription = command
                .entity
                .subscription(name)
                .map_err(|_| PolicyAdminError::InvalidInput)?;
            Ok(CommandRequirement::Operational {
                scope: entity_scope(namespace_root, &subscription)?,
                role: R::EntityManage,
            })
        }

        C::ExpireLocks
        | C::ExpireMessages
        | C::ExpireSessionLocks
        | C::ActivateScheduled
        | C::ExpireDuplicateHistory => Ok(CommandRequirement::Maintenance),

        C::BeginEntityRetirement | C::ContinueEntityRetirement { .. } => {
            Err(PolicyAdminError::UnsupportedOperation)
        }
    }
}

/// Derives required scope and authority strictly from the typed `ReadQuery`.
pub(crate) fn derive_read_requirement(
    namespace_root: &ResourceScope,
    query: &ReadQuery,
) -> Result<ReadRequirement, PolicyAdminError> {
    const ALL_OPERATIONAL: &[OperationalRole] = &[
        OperationalRole::Send,
        OperationalRole::Listen,
        OperationalRole::EntityManage,
    ];

    match query {
        ReadQuery::NamespacePolicy => Ok(ReadRequirement::StewardPolicy),
        ReadQuery::BindEntity(entity) => Ok(ReadRequirement::OperationalAny {
            scope: entity_scope(namespace_root, entity)?,
            roles: ALL_OPERATIONAL,
        }),
        ReadQuery::ReadySequences { entity, .. } => Ok(ReadRequirement::Operational {
            scope: entity_scope(namespace_root, entity)?,
            role: OperationalRole::Listen,
        }),
        ReadQuery::AdminEntity(entity) => Ok(ReadRequirement::Operational {
            scope: entity_scope(namespace_root, entity)?,
            role: OperationalRole::EntityManage,
        }),
        ReadQuery::AdminSubscription { topic, name } => {
            let subscription = topic
                .subscription(name)
                .map_err(|_| PolicyAdminError::InvalidInput)?;
            Ok(ReadRequirement::Operational {
                scope: entity_scope(namespace_root, &subscription)?,
                role: OperationalRole::EntityManage,
            })
        }
        ReadQuery::NativeAdminEntity(_) | ReadQuery::NativeAdminSubscription { .. } => {
            Ok(ReadRequirement::Operational {
                scope: namespace_root.clone(),
                role: OperationalRole::EntityManage,
            })
        }
        ReadQuery::AdminCatalog { .. } => Ok(ReadRequirement::Operational {
            scope: namespace_root.clone(),
            role: OperationalRole::EntityManage,
        }),
        ReadQuery::TimerEntities { .. } | ReadQuery::LastAppliedTime => {
            Ok(ReadRequirement::Maintenance)
        }
        ReadQuery::ValidateTransactionTarget { .. }
        | ReadQuery::ForwardingPending { .. }
        | ReadQuery::ForwardingSourceLedger(_)
        | ReadQuery::ForwardingDestinationQuota(_) => Err(PolicyAdminError::InvalidInput),
    }
}

pub(crate) fn decode_current_policy(
    profile: &ManagedPolicyProfile,
    current_bytes: Option<&[u8]>,
) -> Result<Option<NamespacePolicyRecord>, PolicyAdminError> {
    let Some(raw) = current_bytes else {
        return Ok(None);
    };
    let record = NamespacePolicyRecord::decode(raw)?;
    if record.authority() != profile.authority() {
        return Err(PolicyAdminError::AuthorityMismatch);
    }
    Ok(Some(record))
}

pub(crate) fn evaluate_policy_mutation(
    profile: &ManagedPolicyProfile,
    issued_at: Timestamp,
    current_bytes: Option<&[u8]>,
    payload: &[u8],
) -> ManagedPolicyWrite<(PolicyMutationReceipt, Arc<NamespacePolicyRecord>), PolicyAdminError> {
    let mutation = match PolicyMutation::decode(payload) {
        Ok(mutation) => mutation,
        Err(error) => return ManagedPolicyWrite::Refused(error),
    };
    let current = match decode_current_policy(profile, current_bytes) {
        Ok(record) => record,
        Err(error) => return ManagedPolicyWrite::Refused(error),
    };
    match apply_policy_mutation(
        profile.authority(),
        profile.verify_profile(),
        current.as_ref(),
        &mutation,
        issued_at.as_millis(),
    ) {
        Ok((next_record, receipt)) => match next_record.encode() {
            Ok(next_policy_bytes) => ManagedPolicyWrite::Applied {
                next_policy_bytes,
                receipt: (receipt, Arc::new(next_record)),
            },
            Err(error) => ManagedPolicyWrite::Refused(error),
        },
        Err(error) => ManagedPolicyWrite::Refused(error),
    }
}

pub(crate) fn evaluate_command_authorization(
    profile: &ManagedPolicyProfile,
    command: &Command,
    current_bytes: Option<&[u8]>,
    actor_evidence: &[u8],
) -> ManagedCommandGate<PolicyAdminError> {
    let actor = match SealedActor::decode_evidence(actor_evidence) {
        Ok(actor) => actor,
        Err(error) => return ManagedCommandGate::Refused(error),
    };
    let record = match decode_current_policy(profile, current_bytes) {
        Ok(Some(record)) => record,
        Ok(None) => return ManagedCommandGate::Refused(PolicyAdminError::PolicyUnavailable),
        Err(error) => return ManagedCommandGate::Refused(error),
    };
    let requirement =
        match derive_command_requirement(profile.authority().namespace_root(), command) {
            Ok(req) => req,
            Err(error) => return ManagedCommandGate::Refused(error),
        };
    match requirement {
        CommandRequirement::Operational { scope, role } => match authorize_operational(
            profile.authority(),
            &record,
            &actor,
            &scope,
            role,
            command.issued_at.as_millis(),
        ) {
            Ok(_) => ManagedCommandGate::Allowed,
            Err(error) => ManagedCommandGate::Refused(error),
        },
        CommandRequirement::Maintenance => {
            ManagedCommandGate::Refused(PolicyAdminError::UnsupportedOperation)
        }
    }
}

pub(crate) fn authorize_read(
    profile: &ManagedPolicyProfile,
    query: &ReadQuery,
    actor: Option<&SealedActor>,
    maintenance: bool,
    current_bytes: Option<&[u8]>,
    owner_time_millis: u64,
) -> Result<Option<RedactedPolicyView>, PolicyAdminError> {
    let requirement = derive_read_requirement(profile.authority().namespace_root(), query)?;
    match requirement {
        ReadRequirement::Maintenance => {
            if maintenance && actor.is_none() {
                Ok(None)
            } else {
                Err(PolicyAdminError::Denied)
            }
        }
        ReadRequirement::StewardPolicy => {
            let actor = actor.ok_or(PolicyAdminError::Unauthenticated)?;
            let record = decode_current_policy(profile, current_bytes)?
                .ok_or(PolicyAdminError::PolicyUnavailable)?;
            authorize_steward(profile.authority(), &record, actor, owner_time_millis)?;
            Ok(Some(record.redacted_view()?))
        }
        ReadRequirement::Operational { scope, role } => {
            let actor = actor.ok_or(PolicyAdminError::Unauthenticated)?;
            let record = decode_current_policy(profile, current_bytes)?
                .ok_or(PolicyAdminError::PolicyUnavailable)?;
            authorize_operational(
                profile.authority(),
                &record,
                actor,
                &scope,
                role,
                owner_time_millis,
            )?;
            Ok(None)
        }
        ReadRequirement::OperationalAny { scope, roles } => {
            let actor = actor.ok_or(PolicyAdminError::Unauthenticated)?;
            let record = decode_current_policy(profile, current_bytes)?
                .ok_or(PolicyAdminError::PolicyUnavailable)?;
            authorize_operational_any(
                profile.authority(),
                &record,
                actor,
                &scope,
                roles,
                owner_time_millis,
            )?;
            Ok(None)
        }
    }
}
