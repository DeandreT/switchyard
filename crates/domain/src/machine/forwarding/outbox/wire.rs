//! Frozen postcard DTOs for the V18 original and V1 outbox rows.

use serde::{Deserialize, Serialize};

use crate::{
    DestinationAcknowledgement, DestinationCommitEffect, DestinationCommitProof,
    DestinationDeliveryOutcome, DestinationQuotaCharge, DestinationRetryableRefusal,
    DestinationTerminalRefusal, DurableProposalError as Error, EntityBinding, EntityBindingKind,
    EntityPath, ForwardingAtomicityRequirement, ForwardingDestinationRole, ForwardingOperationId,
    ForwardingPlan, ForwardingSourceRole, NamespaceName, PlacementBoundAuthority,
    ResolvedForwardingDestination, ResolvedForwardingSource, SequenceNumber, TransactionPlacement,
};

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Authority {
    pub fingerprint: [u8; 32],
    pub path: String,
    kind: Kind,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
enum Kind {
    Queue,
    Topic,
    Subscription,
}

impl Authority {
    pub fn capture(authority: &PlacementBoundAuthority) -> Self {
        Self {
            fingerprint: *authority.placement().fingerprint(),
            path: authority.target().as_str().to_owned(),
            kind: match authority.kind() {
                EntityBindingKind::Queue => Kind::Queue,
                EntityBindingKind::Topic => Kind::Topic,
                EntityBindingKind::Subscription => Kind::Subscription,
            },
            generation: authority.generation(),
        }
    }

    pub fn resolve(&self, namespace: &NamespaceName) -> Result<PlacementBoundAuthority, Error> {
        let path = EntityPath::from_internal(&self.path).map_err(|_| Error::InvalidIdentifier)?;
        let kind = match self.kind {
            Kind::Queue => EntityBindingKind::Queue,
            Kind::Topic => EntityBindingKind::Topic,
            Kind::Subscription => EntityBindingKind::Subscription,
        };
        if self.generation == 0
            || path.as_str() != self.path
            || !super::super::super::incarnations::owner_kind_matches(&path, kind.into())
            || path.is_dead_letter_queue()
            || path.is_management()
        {
            return Err(Error::InvalidAuthority);
        }
        TransactionPlacement::new(namespace.clone(), self.fingerprint)
            .bind_authority(EntityBinding::new(
                namespace.clone(),
                path.clone(),
                path,
                kind,
                self.generation,
            ))
            .map_err(|_| Error::InvalidAuthority)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Route {
    source_role: SourceRole,
    source_parent_topic: Option<Authority>,
    source_max_message_bytes: u64,
    destination: Authority,
    destination_max_message_bytes: u64,
    destination_subscription_count: Option<u64>,
    pub minimum_destination_term: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
enum SourceRole {
    Queue,
    QueueDeadLetter,
    TopicTransfer,
    Subscription,
    SubscriptionDeadLetter,
}

impl Route {
    pub fn capture(plan: &ForwardingPlan, minimum_destination_term: u64) -> Self {
        Self {
            source_role: match plan.source().role() {
                ForwardingSourceRole::Queue => SourceRole::Queue,
                ForwardingSourceRole::QueueDeadLetter => SourceRole::QueueDeadLetter,
                ForwardingSourceRole::TopicTransfer => SourceRole::TopicTransfer,
                ForwardingSourceRole::Subscription => SourceRole::Subscription,
                ForwardingSourceRole::SubscriptionDeadLetter => SourceRole::SubscriptionDeadLetter,
            },
            source_parent_topic: plan.source().parent_topic().map(Authority::capture),
            source_max_message_bytes: plan.source().max_message_bytes() as u64,
            destination: Authority::capture(plan.destination().authority()),
            destination_max_message_bytes: plan.destination().max_message_bytes() as u64,
            destination_subscription_count: plan
                .destination()
                .subscription_count()
                .map(|n| n as u64),
            minimum_destination_term,
        }
    }

    pub fn plan(&self, source: PlacementBoundAuthority) -> Result<ForwardingPlan, Error> {
        let namespace = source.namespace();
        let parent = self
            .source_parent_topic
            .as_ref()
            .map(|a| a.resolve(namespace))
            .transpose()?;
        let destination = self.destination.resolve(namespace)?;
        let destination_role = ForwardingDestinationRole::from_binding_kind(destination.kind())
            .map_err(|_| Error::InvalidAuthority)?;
        let source_role = match self.source_role {
            SourceRole::Queue => ForwardingSourceRole::Queue,
            SourceRole::QueueDeadLetter => ForwardingSourceRole::QueueDeadLetter,
            SourceRole::TopicTransfer => ForwardingSourceRole::TopicTransfer,
            SourceRole::Subscription => ForwardingSourceRole::Subscription,
            SourceRole::SubscriptionDeadLetter => ForwardingSourceRole::SubscriptionDeadLetter,
        };
        let source = ResolvedForwardingSource::from_verified_profile(
            source_role,
            source,
            parent,
            platform_size(self.source_max_message_bytes)?,
        )
        .map_err(|_| Error::InvalidAuthority)?;
        let destination = ResolvedForwardingDestination::from_verified_profile(
            destination_role,
            destination,
            platform_size(self.destination_max_message_bytes)?,
            self.destination_subscription_count
                .map(platform_size)
                .transpose()?,
        )
        .map_err(|_| Error::InvalidAuthority)?;
        ForwardingPlan::from_resolved(
            source,
            destination,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        )
        .map_err(|_| Error::InvalidAuthority)
    }
}

fn platform_size(size: u64) -> Result<usize, Error> {
    usize::try_from(size).map_err(|_| Error::IntegerOutOfRange)
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) enum Outcome {
    Acknowledged(Box<Acknowledgement>),
    Missing,
    Ambiguous,
    DestinationUnavailable,
    DestinationQuotaExceeded,
    DeadlineExpiredBeforeAdmission,
    StaleDestinationAuthority,
    MessageTooLargeForDestination,
    UnsupportedDestinationProfile,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Acknowledgement {
    source: Authority,
    obligation_sequence: u64,
    destination: Authority,
    term: u64,
    index: u64,
    destination_sequence: u64,
    topic_copies: Option<u64>,
    // Some(n) is first commit; None is an idempotent duplicate.
    first_charge: Option<u64>,
}

impl Outcome {
    pub fn capture(outcome: &DestinationDeliveryOutcome) -> Self {
        match outcome {
            DestinationDeliveryOutcome::Acknowledged(ack) => {
                Self::Acknowledged(Box::new(Acknowledgement {
                    source: Authority::capture(ack.operation_id().source_authority()),
                    obligation_sequence: ack.operation_id().obligation_sequence().as_u64(),
                    destination: Authority::capture(ack.destination_authority()),
                    term: ack.destination_term(),
                    index: ack.destination_commit_index(),
                    destination_sequence: ack.effect().sequence().as_u64(),
                    topic_copies: match ack.effect() {
                        DestinationCommitEffect::QueueEnqueued { .. } => None,
                        DestinationCommitEffect::TopicPublished {
                            copied_subscriptions,
                            ..
                        } => Some(copied_subscriptions as u64),
                    },
                    first_charge: match ack.quota_charge() {
                        DestinationQuotaCharge::ChargedOnce { bytes } => Some(bytes),
                        DestinationQuotaCharge::ZeroDuplicate => None,
                        DestinationQuotaCharge::NoneRefused => {
                            unreachable!("validated acknowledgement")
                        }
                    },
                }))
            }
            DestinationDeliveryOutcome::MissingAcknowledgement => Self::Missing,
            DestinationDeliveryOutcome::Ambiguous => Self::Ambiguous,
            DestinationDeliveryOutcome::RetryableRefusal(reason) => match reason {
                DestinationRetryableRefusal::DestinationUnavailable => Self::DestinationUnavailable,
                DestinationRetryableRefusal::DestinationQuotaExceeded => {
                    Self::DestinationQuotaExceeded
                }
                DestinationRetryableRefusal::DeadlineExpiredBeforeAdmission => {
                    Self::DeadlineExpiredBeforeAdmission
                }
            },
            DestinationDeliveryOutcome::TerminalRefusal(reason) => match reason {
                DestinationTerminalRefusal::StaleDestinationAuthority => {
                    Self::StaleDestinationAuthority
                }
                DestinationTerminalRefusal::MessageTooLargeForDestination => {
                    Self::MessageTooLargeForDestination
                }
                DestinationTerminalRefusal::UnsupportedDestinationProfile => {
                    Self::UnsupportedDestinationProfile
                }
            },
        }
    }

    pub fn resolve(&self, namespace: &NamespaceName) -> Result<DestinationDeliveryOutcome, Error> {
        use DestinationDeliveryOutcome as D;
        Ok(match self {
            Self::Acknowledged(ack) => {
                let operation_id = ForwardingOperationId::new(
                    ack.source.resolve(namespace)?,
                    SequenceNumber::new(ack.obligation_sequence),
                )
                .map_err(|_| Error::InvalidAuthority)?;
                let destination = ack.destination.resolve(namespace)?;
                let sequence = SequenceNumber::new(ack.destination_sequence);
                let commit = DestinationCommitProof {
                    term: ack.term,
                    commit_index: ack.index,
                    effect: match ack.topic_copies {
                        Some(copies) => DestinationCommitEffect::TopicPublished {
                            sequence,
                            copied_subscriptions: platform_size(copies)?,
                        },
                        None => DestinationCommitEffect::QueueEnqueued { sequence },
                    },
                };
                let result = match ack.first_charge {
                    Some(bytes) => DestinationAcknowledgement::first_commit(
                        operation_id,
                        destination,
                        commit,
                        bytes,
                    ),
                    None => DestinationAcknowledgement::duplicate_commit(
                        operation_id,
                        destination,
                        commit,
                    ),
                };
                D::acknowledged(result.map_err(|_| Error::InvalidAuthority)?)
            }
            Self::Missing => D::MissingAcknowledgement,
            Self::Ambiguous => D::Ambiguous,
            Self::DestinationUnavailable => {
                D::RetryableRefusal(DestinationRetryableRefusal::DestinationUnavailable)
            }
            Self::DestinationQuotaExceeded => {
                D::RetryableRefusal(DestinationRetryableRefusal::DestinationQuotaExceeded)
            }
            Self::DeadlineExpiredBeforeAdmission => {
                D::RetryableRefusal(DestinationRetryableRefusal::DeadlineExpiredBeforeAdmission)
            }
            Self::StaleDestinationAuthority => {
                D::TerminalRefusal(DestinationTerminalRefusal::StaleDestinationAuthority)
            }
            Self::MessageTooLargeForDestination => {
                D::TerminalRefusal(DestinationTerminalRefusal::MessageTooLargeForDestination)
            }
            Self::UnsupportedDestinationProfile => {
                D::TerminalRefusal(DestinationTerminalRefusal::UnsupportedDestinationProfile)
            }
        })
    }
}
