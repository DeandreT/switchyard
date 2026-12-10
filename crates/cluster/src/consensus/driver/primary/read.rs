use domain::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogKind, AdminCatalogPage, BrokerError,
    EntityBinding, EntityPath, NamespaceName, SequenceNumber, StateMachine, SubscriptionName,
    Timestamp,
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
}

impl ReadQuery {
    pub(super) fn variable_bytes(&self) -> usize {
        match self {
            Self::BindEntity(entity)
            | Self::AdminEntity(entity)
            | Self::ReadySequences { entity, .. } => entity.as_str().len(),
            Self::AdminSubscription { topic, name } => topic.as_str().len() + name.as_str().len(),
            Self::AdminCatalog { after, .. } => {
                after.as_ref().map_or(0, |cursor| cursor.as_bytes().len())
            }
            Self::TimerEntities { after, .. } => {
                after.as_ref().map_or(0, |entity| entity.as_str().len())
            }
            Self::LastAppliedTime | Self::NamespacePolicy => 0,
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
            _ => Ok(()),
        }
    }

    pub(in crate::consensus::driver) fn execute<S: StateStore>(
        self,
        machine: &StateMachine<S>,
        namespace: &NamespaceName,
    ) -> Result<ReadValue, PrimaryError> {
        match self {
            Self::BindEntity(entity) => {
                Ok(ReadValue::Binding(machine.bind_entity(namespace, &entity)?))
            }
            Self::ReadySequences { entity, limit } => Ok(ReadValue::ReadySequences(
                machine.ready_sequences(namespace, &entity, limit)?,
            )),
            Self::AdminEntity(entity) => {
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
            Self::AdminSubscription { topic, name } => Ok(ReadValue::AdminEntry(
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
        }
    }
}
