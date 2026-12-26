use domain::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogKind, AdminCatalogPage, BoundCommand,
    BrokerError, Command, CommandKind, DurableProposal, DurableProposalAuthority, EntityBinding,
    EntityPath, ForwardingDestinationQuota, ForwardingOutboxEntry, ForwardingOutboxLedger,
    MAX_FORWARDING_OUTBOX_PAGE, NamespaceName, PlacementBoundAuthority, SequenceNumber,
    StateMachine, SubscriptionName, Timestamp, TransactionPlacement, TransactionTargetRole,
};
use storage::StateStore;

use super::PrimaryError;

pub const MAX_READY_SEQUENCES: usize = 256;
/// A bounded timer page includes one lookahead entity.
pub const MAX_TIMER_ENTITY_PAGE: usize = 1_025;

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub enum TimerEntityKind {
    Queue,
    Topic,
}

/// The only non-mutating reads exposed by the primary. Each runs in a single
/// owner turn after a fresh quorum barrier and actual application catch-up.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum ReadQuery {
    BindEntity(EntityPath),
    ReadySequences {
        entity: EntityPath,
        limit: usize,
    },
    AdminEntity(EntityPath),
    AdminSubscription {
        topic: EntityPath,
        name: SubscriptionName,
    },
    AdminCatalog {
        kind: AdminCatalogKind,
        after: Option<AdminCatalogCursor>,
        limit: usize,
    },
    TimerEntities {
        kind: TimerEntityKind,
        after: Option<EntityPath>,
        limit: usize,
    },
    LastAppliedTime,
    /// Consistent redacted namespace policy read (managed mode only; rejected
    /// on unauthenticated `SWLOCAL1` loopback).
    NamespacePolicy,
    ValidateTransactionTarget {
        /// Canonical bound `ExpireLocks` envelope carrying the retained
        /// [`EntityBinding`] without exposing a raw binding constructor.
        binding: Vec<u8>,
        role: TransactionTargetRole,
    },
    /// Managed native entity definition read requiring namespace-root
    /// `EntityManage` at the owner (rejected on unauthenticated `SWLOCAL1`).
    NativeAdminEntity(EntityPath),
    /// Managed native subscription definition read requiring namespace-root
    /// `EntityManage` at the owner (rejected on unauthenticated `SWLOCAL1`).
    NativeAdminSubscription {
        topic: EntityPath,
        name: SubscriptionName,
    },
    /// Local worker and owner diagnostics, never part of a transport schema.
    #[serde(skip)]
    ForwardingPending {
        source: Box<PlacementBoundAuthority>,
        after: Option<SequenceNumber>,
        limit: usize,
    },
    #[serde(skip)]
    ForwardingSourceLedger(Box<PlacementBoundAuthority>),
    #[serde(skip)]
    ForwardingDestinationQuota(Box<PlacementBoundAuthority>),
}

#[derive(Debug, Eq, PartialEq)]
pub enum ReadValue {
    Binding(EntityBinding),
    ReadySequences(Vec<SequenceNumber>),
    AdminEntry(Option<AdminCatalogEntry>),
    AdminPage(AdminCatalogPage),
    TimerEntities(Vec<EntityPath>),
    LastAppliedTime(Timestamp),
    NamespacePolicy(auth::policy_admin::RedactedPolicyView),
    TransactionTargetValid,
    ForwardingPending(Vec<ForwardingOutboxEntry>),
    ForwardingSourceLedger(Option<ForwardingOutboxLedger>),
    ForwardingDestinationQuota(Option<ForwardingDestinationQuota>),
}

impl ReadQuery {
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub(in crate::consensus::driver) fn check_protected(
        &self,
        queue: &EntityPath,
    ) -> Result<(), PrimaryError> {
        match self {
            Self::BindEntity(entity) | Self::ReadySequences { entity, .. } if entity == queue => {
                self.validate()
            }
            _ => Err(PrimaryError::InvalidRead),
        }
    }

    pub(super) fn forwarding_authority(&self) -> Option<&PlacementBoundAuthority> {
        match self {
            Self::ForwardingPending { source, .. }
            | Self::ForwardingSourceLedger(source)
            | Self::ForwardingDestinationQuota(source) => Some(source),
            _ => None,
        }
    }

    pub fn validate_transaction_target(
        binding: EntityBinding,
        role: TransactionTargetRole,
    ) -> Result<Self, PrimaryError> {
        let marker = Command::new(
            binding.namespace().clone(),
            binding.target().clone(),
            Timestamp::UNIX_EPOCH,
            CommandKind::ExpireLocks,
        );
        let encoded = DurableProposal::bound(BoundCommand::new(binding, marker))?.encode()?;
        Ok(Self::ValidateTransactionTarget {
            binding: encoded,
            role,
        })
    }

    pub(super) fn variable_bytes(&self) -> usize {
        match self {
            Self::BindEntity(entity)
            | Self::AdminEntity(entity)
            | Self::NativeAdminEntity(entity)
            | Self::ReadySequences { entity, .. } => entity.as_str().len(),
            Self::AdminSubscription { topic, name }
            | Self::NativeAdminSubscription { topic, name } => {
                topic.as_str().len() + name.as_str().len()
            }
            Self::AdminCatalog { after, .. } => {
                after.as_ref().map_or(0, |cursor| cursor.as_bytes().len())
            }
            Self::TimerEntities { after, .. } => {
                after.as_ref().map_or(0, |entity| entity.as_str().len())
            }
            Self::LastAppliedTime | Self::NamespacePolicy => 0,
            Self::ValidateTransactionTarget { binding, .. } => binding.len(),
            Self::ForwardingPending { source, .. }
            | Self::ForwardingSourceLedger(source)
            | Self::ForwardingDestinationQuota(source) => {
                size_of::<PlacementBoundAuthority>()
                    + 2 * source.namespace().as_str().len()
                    + source.target().as_str().len()
                    + source.owner().as_str().len()
            }
        }
    }

    pub(super) fn validate(&self) -> Result<(), PrimaryError> {
        match self {
            Self::ReadySequences { limit, .. } if !(1..=MAX_READY_SEQUENCES).contains(limit) => {
                Err(PrimaryError::InvalidRead)
            }
            Self::TimerEntities { limit, .. } if *limit > MAX_TIMER_ENTITY_PAGE => {
                Err(PrimaryError::InvalidRead)
            }
            Self::ValidateTransactionTarget { binding, .. }
                if binding.is_empty() || binding.len() > 2048 =>
            {
                Err(PrimaryError::InvalidRead)
            }
            Self::ForwardingPending { limit, .. }
                if !(1..=MAX_FORWARDING_OUTBOX_PAGE).contains(limit) =>
            {
                Err(PrimaryError::InvalidRead)
            }
            _ => Ok(()),
        }
    }

    pub(in crate::consensus::driver) fn execute<S: StateStore>(
        self,
        machine: &StateMachine<S>,
        namespace: &NamespaceName,
        placement: &TransactionPlacement,
    ) -> Result<ReadValue, PrimaryError> {
        if let Some(authority) = self.forwarding_authority()
            && (authority.placement() != placement
                || authority.is_shadow()
                || authority.generation() == 0)
        {
            return Err(PrimaryError::InvalidRead);
        }
        match self {
            Self::BindEntity(entity) => {
                Ok(ReadValue::Binding(machine.bind_entity(namespace, &entity)?))
            }
            Self::ReadySequences { entity, limit } => Ok(ReadValue::ReadySequences(
                machine.ready_sequences(namespace, &entity, limit)?,
            )),
            Self::AdminEntity(entity) | Self::NativeAdminEntity(entity) => {
                // Exactly one owner turn for both probes, as in the standalone
                // broker; the namespace and entity cannot change between them.
                let entry = match machine.admin_queue(namespace, &entity)? {
                    Some(queue) => Some(AdminCatalogEntry::Queue(queue)),
                    None => machine
                        .admin_topic(namespace, &entity)?
                        .map(AdminCatalogEntry::Topic),
                };
                Ok(ReadValue::AdminEntry(entry))
            }
            Self::AdminSubscription { topic, name }
            | Self::NativeAdminSubscription { topic, name } => Ok(ReadValue::AdminEntry(
                machine
                    .admin_subscription(namespace, &topic, &name)?
                    .map(AdminCatalogEntry::Subscription),
            )),
            Self::AdminCatalog { kind, after, limit } => Ok(ReadValue::AdminPage(
                machine.admin_catalog_page(namespace, kind, after.as_ref(), limit)?,
            )),
            Self::TimerEntities { kind, after, limit } => {
                let after = after.map(|entity| (namespace.clone(), entity));
                let rows = match kind {
                    TimerEntityKind::Queue => machine.queues_after(after.as_ref(), limit)?,
                    TimerEntityKind::Topic => machine.topics_after(after.as_ref(), limit)?,
                };
                // Committed application is namespace-exclusive. Refuse any
                // foreign row rather than re-labeling it for timer mutation.
                let entities = rows
                    .into_iter()
                    .map(|(owner, entity)| {
                        if &owner != namespace {
                            return Err(BrokerError::MalformedIndexKey);
                        }
                        Ok(entity)
                    })
                    .collect::<Result<_, _>>()?;
                Ok(ReadValue::TimerEntities(entities))
            }
            Self::LastAppliedTime => Ok(ReadValue::LastAppliedTime(machine.last_applied_time()?)),
            Self::NamespacePolicy => Err(PrimaryError::InvalidRead),
            Self::ForwardingPending {
                source,
                after,
                limit,
            } => Ok(ReadValue::ForwardingPending(
                machine.pending_forwarding_outbox(&source, after, limit)?,
            )),
            Self::ForwardingSourceLedger(source) => Ok(ReadValue::ForwardingSourceLedger(
                machine.forwarding_outbox_ledger(&source)?,
            )),
            Self::ForwardingDestinationQuota(destination) => {
                Ok(ReadValue::ForwardingDestinationQuota(
                    machine.forwarding_destination_quota(&destination)?,
                ))
            }
            Self::ValidateTransactionTarget { binding, role } => {
                let proposal =
                    DurableProposal::decode(&binding).map_err(|_| PrimaryError::InvalidRead)?;
                let command = proposal.command();
                let DurableProposalAuthority::Bound(bound) = proposal.authority() else {
                    return Err(PrimaryError::InvalidRead);
                };
                if command.issued_at != Timestamp::UNIX_EPOCH
                    || !matches!(command.kind, CommandKind::ExpireLocks)
                    || bound.namespace() != namespace
                {
                    return Err(PrimaryError::InvalidRead);
                }
                let authority = placement
                    .bind_authority(bound.clone())
                    .map_err(|error| PrimaryError::Read(error.into_broker_error()))?;
                machine
                    .resolve_transaction_target(placement, &authority, role)
                    .map_err(|error| PrimaryError::Read(error.into_broker_error()))?;
                Ok(ReadValue::TransactionTargetValid)
            }
        }
    }
}
