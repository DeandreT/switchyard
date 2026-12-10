//! Immutable forwarding placement, retained authority, quota ownership, and
//! acknowledged-destination completion contract (#40 / #513).
//!
//! This module defines the read-only placement and accounting boundary for
//! durable forwarding on top of the landed same-group [`TransactionPlacement`]
//! contract (#39 / #536):
//!
//! - Source and destination authorities are derived exclusively from verified
//!   fixed consensus identities (`TransactionPlacement`) and unchanged retained
//!   [`EntityBinding`] incarnations. Neither placement nor authority is ever
//!   accepted from caller wire fields or migrated across groups.
//! - Forwarding stays within one canonical namespace and supports both
//!   [`ForwardingTopology::SamePlacement`] and
//!   [`ForwardingTopology::CrossPlacement`] routes using asynchronous durable
//!   source outbox custody (#514), idempotent at-least-once destination
//!   delivery (#515), and verified destination acknowledgement.
//! - Source and destination admission and quota ownership remain strictly
//!   separate: the source owner admits and charges its outbox obligation at
//!   source commit and releases it only on a verified destination
//!   acknowledgement; the destination owner independently authorizes, admits,
//!   and charges its own quota once on first commit with zero second effect or
//!   charge on duplicate retries.
//! - Cross-placement atomicity and atomic forwarding commits are strictly
//!   refused and can never be planned as a [`super::PlacementGroupTransaction`].
//!
//! This module performs no storage writes, reads no `Clock`, and defines no
//! durable outbox (#514) or delivery worker (#515) state or wire formats.

mod accounting;
pub(crate) mod delivery;
pub(crate) mod outbox;

pub use accounting::{
    DestinationAcknowledgement, DestinationChargeRule, DestinationCommitEffect,
    DestinationCommitProof, DestinationDeliveryOutcome, DestinationDeliveryStatus,
    DestinationQuotaCharge, DestinationQuotaOwnership, DestinationRetryableRefusal,
    DestinationTerminalRefusal, DuplicateDeliveryQuotaRule, ForwardingCompletionError,
    ForwardingOperationId, ForwardingQuotaAccount, ForwardingQuotaError, ForwardingQuotaOwner,
    ForwardingQuotaOwnership, SourceCompletionDecision, SourceOutboxChargeRule,
    SourceOutboxReleaseRule, SourceQuotaOwnership, VerifiedSourceCompletion,
};

use storage::StateStore;
use thiserror::Error;

use crate::{
    BrokerError, EntityBinding, EntityBindingKind, EntityPath, SequenceNumber,
    validate_transaction_amqp_bytes,
};

use self::accounting::{
    verify_effect_matches_destination, verify_expected_operation, verify_status_and_quota_charge,
};
use super::{
    InheritedShadowPlacement, PlacementBoundAuthority, ResolvedQueueTarget,
    ResolvedSubscriptionTarget, ResolvedTopicTarget, StateMachine, TransactionError,
    TransactionPlacement, TransactionPlacementError, TransactionTargetRole,
    parse_canonical_subscription_path,
};

/// Maximum number of forwarding hops a single message chain may traverse
/// (matching Service Bus's 4-hop auto-forwarding ceiling).
///
/// Single-hop placement planning catches immediate self-loops (`A -> A` and
/// `subscription -> parent topic`); transitive cycles (`A -> B -> A`) are
/// bounded across hops by enforcing this ceiling in #514 / #515.
pub const MAX_FORWARDING_HOPS: u8 = 4;

/// Advances a message's forwarding hop count by one, refusing chains that have
/// already reached [`MAX_FORWARDING_HOPS`].
pub const fn check_forwarding_hop_count(current_hops: u8) -> Result<u8, ForwardingPlacementError> {
    if current_hops >= MAX_FORWARDING_HOPS {
        return Err(ForwardingPlacementError::HopLimitExceeded {
            hops: current_hops,
            maximum: MAX_FORWARDING_HOPS,
        });
    }
    Ok(current_hops + 1)
}

/// Which autonomous side of a forwarding route owns an admission check,
/// authority binding, or quota ledger charge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingSide {
    Source,
    Destination,
}

/// Explicit role of the forwarding source entity within its immutable source
/// placement group.
///
/// Dead-letter forwarding (`QueueDeadLetter`, `SubscriptionDeadLetter`) always
/// binds to the parent primary owner's retained authority; presenting a direct
/// `/$deadletterqueue` shadow alias as explicit authority is always refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingSourceRole {
    /// Ordinary non-session, non-finite queue forwarding or transfer source.
    Queue,
    /// Dead-letter forwarding originating from an ordinary queue's inherited
    /// dead-letter shadow (retained authority is the parent queue).
    QueueDeadLetter,
    /// Ordinary non-session, non-finite topic acting as a via/transfer source.
    TopicTransfer,
    /// Ordinary non-session, non-finite subscription forwarding source whose
    /// placement is inherited from its live parent topic.
    Subscription,
    /// Dead-letter forwarding originating from a subscription's inherited
    /// dead-letter shadow (retained authority is the parent subscription).
    SubscriptionDeadLetter,
}

impl ForwardingSourceRole {
    /// The exact [`EntityBindingKind`] required for this source role.
    pub const fn expected_kind(self) -> EntityBindingKind {
        match self {
            Self::Queue | Self::QueueDeadLetter => EntityBindingKind::Queue,
            Self::TopicTransfer => EntityBindingKind::Topic,
            Self::Subscription | Self::SubscriptionDeadLetter => EntityBindingKind::Subscription,
        }
    }

    /// Maps this forwarding source role to the underlying same-group
    /// [`TransactionTargetRole`] used for read-only live entity validation.
    pub const fn transaction_target_role(self) -> TransactionTargetRole {
        match self {
            Self::Queue | Self::QueueDeadLetter => TransactionTargetRole::QueueSend,
            Self::TopicTransfer => TransactionTargetRole::TopicPublish,
            Self::Subscription | Self::SubscriptionDeadLetter => {
                TransactionTargetRole::SubscriptionSettle
            }
        }
    }

    /// Whether forwarding originates from the owner's inherited dead-letter
    /// shadow rather than its primary active log.
    pub const fn is_dead_letter_origin(self) -> bool {
        matches!(self, Self::QueueDeadLetter | Self::SubscriptionDeadLetter)
    }

    /// Pure canonical target-path validation run before any store or quorum read.
    pub fn validate_target_path(self, target: &EntityPath) -> Result<(), ForwardingPlacementError> {
        self.transaction_target_role()
            .validate_target_path(target)
            .map_err(|error| ForwardingPlacementError::from_side(ForwardingSide::Source, error))
    }
}

/// Explicit role of the forwarding destination entity within its immutable
/// destination placement group.
///
/// Subscriptions and dead-letter shadows can never be direct forwarding
/// destinations and are unrepresentable here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingDestinationRole {
    /// Ordinary non-session, non-finite destination queue.
    Queue,
    /// Ordinary non-session, non-finite destination topic whose complete live
    /// subscription topology is validated in the destination placement.
    Topic,
}

impl ForwardingDestinationRole {
    /// The exact [`EntityBindingKind`] required for this destination role.
    pub const fn expected_kind(self) -> EntityBindingKind {
        match self {
            Self::Queue => EntityBindingKind::Queue,
            Self::Topic => EntityBindingKind::Topic,
        }
    }

    /// Maps this forwarding destination role to the underlying same-group
    /// [`TransactionTargetRole`] used for read-only live entity validation.
    pub const fn transaction_target_role(self) -> TransactionTargetRole {
        match self {
            Self::Queue => TransactionTargetRole::QueueSend,
            Self::Topic => TransactionTargetRole::TopicPublish,
        }
    }

    /// Classifies an [`EntityBindingKind`] as an eligible forwarding
    /// destination role, strictly refusing direct subscription destinations.
    pub const fn from_binding_kind(
        kind: EntityBindingKind,
    ) -> Result<Self, ForwardingPlacementError> {
        match kind {
            EntityBindingKind::Queue => Ok(Self::Queue),
            EntityBindingKind::Topic => Ok(Self::Topic),
            EntityBindingKind::Subscription => {
                Err(ForwardingPlacementError::IneligibleDestinationKind { found: kind })
            }
        }
    }

    /// Pure canonical target-path validation run before any store or quorum read.
    ///
    /// Classifies dead-letter shadow aliases as [`ForwardingPlacementError::ShadowAlias`]
    /// and direct subscription paths as
    /// [`ForwardingPlacementError::IneligibleDestinationKind`].
    pub fn validate_target_path(self, target: &EntityPath) -> Result<(), ForwardingPlacementError> {
        if target.is_dead_letter_queue() {
            return Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Destination,
            });
        }
        if target.is_subscription() {
            return Err(ForwardingPlacementError::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            });
        }
        self.transaction_target_role()
            .validate_target_path(target)
            .map_err(|error| {
                ForwardingPlacementError::from_side(ForwardingSide::Destination, error)
            })
    }
}

/// Placement relationship between source and destination within one canonical
/// namespace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingTopology {
    /// Source and destination share one immutable placement group (identical
    /// canonical namespace and canonical 32-byte consensus fingerprint).
    SamePlacement,
    /// Source and destination share one canonical namespace but live in
    /// distinct immutable placement groups (different consensus fingerprints).
    CrossPlacement,
}

/// Caller-requested execution atomicity when planning a forwarding route.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingAtomicityRequirement {
    /// Asynchronous durable source outbox (#514) + idempotent at-least-once
    /// destination delivery (#515) + verified destination acknowledgement.
    DurableOutboxAtLeastOnce,
    /// Single-commit atomicity across source and destination. Strictly refused
    /// for cross-placement routes and for forwarding obligations.
    AtomicCommit,
}

/// Execution guarantee conferred by every accepted [`ForwardingPlan`].
///
/// Cross-group distributed atomicity is unrepresentable here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingDeliveryGuarantee {
    AtLeastOnceIdempotent,
}

/// Validated live forwarding source resolved within one immutable source
/// placement without reading `Clock` or mutating storage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedForwardingSource {
    role: ForwardingSourceRole,
    authority: PlacementBoundAuthority,
    parent_topic: Option<PlacementBoundAuthority>,
    dead_letter_shadow: Option<InheritedShadowPlacement>,
    max_message_bytes: usize,
}

impl ResolvedForwardingSource {
    /// Constructs a validated forwarding source value object from already
    /// quorum-verified profile metadata (for example, from
    /// `cluster::consensus::forwarding`).
    ///
    /// Re-enforces every pure authority, path, kind, non-shadow, generation,
    /// parent-topic inheritance, and message-size invariant so invalid states
    /// remain unrepresentable across crate boundaries. Constructing this value
    /// confers no write lease or execution authority.
    pub fn from_verified_profile(
        role: ForwardingSourceRole,
        authority: PlacementBoundAuthority,
        parent_topic: Option<PlacementBoundAuthority>,
        max_message_bytes: usize,
    ) -> Result<Self, ForwardingPlacementError> {
        validate_source_authority_shape(&authority, role)?;
        if max_message_bytes == 0 {
            return Err(ForwardingPlacementError::InvalidProfile {
                side: ForwardingSide::Source,
                reason: "max_message_bytes must be nonzero",
            });
        }
        match role {
            ForwardingSourceRole::Queue
            | ForwardingSourceRole::QueueDeadLetter
            | ForwardingSourceRole::TopicTransfer => {
                if parent_topic.is_some() {
                    return Err(ForwardingPlacementError::InvalidProfile {
                        side: ForwardingSide::Source,
                        reason: "non-subscription forwarding source cannot carry a parent topic",
                    });
                }
            }
            ForwardingSourceRole::Subscription | ForwardingSourceRole::SubscriptionDeadLetter => {
                let Some(ref parent) = parent_topic else {
                    return Err(ForwardingPlacementError::InvalidProfile {
                        side: ForwardingSide::Source,
                        reason: "subscription forwarding source requires a validated parent topic",
                    });
                };
                validate_inherited_parent_topic(&authority, parent)?;
            }
        }
        Ok(Self {
            role,
            authority,
            parent_topic,
            dead_letter_shadow: None,
            max_message_bytes,
        })
    }

    pub const fn role(&self) -> ForwardingSourceRole {
        self.role
    }

    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn parent_topic(&self) -> Option<&PlacementBoundAuthority> {
        self.parent_topic.as_ref()
    }

    pub fn dead_letter_shadow(&self) -> Option<&InheritedShadowPlacement> {
        self.dead_letter_shadow.as_ref()
    }

    pub const fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    fn quota_owner(&self) -> ForwardingQuotaOwner {
        ForwardingQuotaOwner::new(
            ForwardingSide::Source,
            self.authority.clone(),
            self.parent_topic.clone(),
        )
    }
}

/// Validated live forwarding destination resolved within one immutable
/// destination placement without reading `Clock` or mutating storage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedForwardingDestination {
    role: ForwardingDestinationRole,
    authority: PlacementBoundAuthority,
    max_message_bytes: usize,
    subscription_count: Option<usize>,
}

impl ResolvedForwardingDestination {
    /// Constructs a validated forwarding destination from already
    /// quorum-verified profile metadata.
    pub fn from_verified_profile(
        role: ForwardingDestinationRole,
        authority: PlacementBoundAuthority,
        max_message_bytes: usize,
        subscription_count: Option<usize>,
    ) -> Result<Self, ForwardingPlacementError> {
        validate_destination_authority_shape(&authority, role)?;
        if max_message_bytes == 0 {
            return Err(ForwardingPlacementError::InvalidProfile {
                side: ForwardingSide::Destination,
                reason: "max_message_bytes must be nonzero",
            });
        }
        if role == ForwardingDestinationRole::Queue && subscription_count.is_some() {
            return Err(ForwardingPlacementError::InvalidProfile {
                side: ForwardingSide::Destination,
                reason: "queue destination cannot carry a topic subscription count",
            });
        }
        Ok(Self {
            role,
            authority,
            max_message_bytes,
            subscription_count,
        })
    }

    pub const fn role(&self) -> ForwardingDestinationRole {
        self.role
    }

    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub const fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    pub const fn subscription_count(&self) -> Option<usize> {
        self.subscription_count
    }

    fn quota_owner(&self) -> ForwardingQuotaOwner {
        ForwardingQuotaOwner::new(ForwardingSide::Destination, self.authority.clone(), None)
    }
}

/// Forwarding placement request pairing explicit source and destination
/// retained authorities, roles, and the caller's requested execution atomicity.
///
/// Deliberately has no `Serialize` or `Deserialize` implementation: placement
/// tokens are derived from verified fixed consensus identities, never caller
/// wire metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingRequest {
    source_role: ForwardingSourceRole,
    source: PlacementBoundAuthority,
    destination_role: ForwardingDestinationRole,
    destination: PlacementBoundAuthority,
    atomicity: ForwardingAtomicityRequirement,
}

impl ForwardingRequest {
    pub fn new(
        source_role: ForwardingSourceRole,
        source: PlacementBoundAuthority,
        destination_role: ForwardingDestinationRole,
        destination: PlacementBoundAuthority,
        atomicity: ForwardingAtomicityRequirement,
    ) -> Self {
        Self {
            source_role,
            source,
            destination_role,
            destination,
            atomicity,
        }
    }

    pub const fn source_role(&self) -> ForwardingSourceRole {
        self.source_role
    }

    pub fn source(&self) -> &PlacementBoundAuthority {
        &self.source
    }

    pub const fn destination_role(&self) -> ForwardingDestinationRole {
        self.destination_role
    }

    pub fn destination(&self) -> &PlacementBoundAuthority {
        &self.destination
    }

    pub const fn atomicity(&self) -> ForwardingAtomicityRequirement {
        self.atomicity
    }
}

/// Validated forwarding placement and quota-ownership plan (#513).
///
/// Carries the immutable source and destination placement bindings, unchanged
/// retained entity authorities, classified [`ForwardingTopology`], explicit
/// [`ForwardingDeliveryGuarantee::AtLeastOnceIdempotent`], and independent
/// [`ForwardingQuotaOwnership`] rules.
///
/// This plan is never a write lease, never reserves destination capacity, and
/// can never be planned as an atomic transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingPlan {
    topology: ForwardingTopology,
    guarantee: ForwardingDeliveryGuarantee,
    source: ResolvedForwardingSource,
    destination: ResolvedForwardingDestination,
    quota: ForwardingQuotaOwnership,
}

impl ForwardingPlan {
    /// Plans forwarding from already-validated live source and destination
    /// authorities, enforcing same-namespace confinement, topology
    /// classification, strict refusal of atomic forwarding / cross-placement
    /// atomicity, and immediate self-forwarding/loop refusal.
    pub fn from_resolved(
        source: ResolvedForwardingSource,
        destination: ResolvedForwardingDestination,
        atomicity: ForwardingAtomicityRequirement,
    ) -> Result<Self, ForwardingPlacementError> {
        let topology = classify_pair_and_enforce_invariants(
            source.role(),
            source.authority(),
            source.parent_topic(),
            destination.role(),
            destination.authority(),
            atomicity,
        )?;
        let quota = ForwardingQuotaOwnership::new(
            source.quota_owner(),
            source.max_message_bytes(),
            destination.quota_owner(),
            destination.max_message_bytes(),
            destination.subscription_count(),
        );
        Ok(Self {
            topology,
            guarantee: ForwardingDeliveryGuarantee::AtLeastOnceIdempotent,
            source,
            destination,
            quota,
        })
    }

    pub const fn topology(&self) -> ForwardingTopology {
        self.topology
    }

    pub const fn guarantee(&self) -> ForwardingDeliveryGuarantee {
        self.guarantee
    }

    pub fn source(&self) -> &ResolvedForwardingSource {
        &self.source
    }

    pub fn destination(&self) -> &ResolvedForwardingDestination {
        &self.destination
    }

    pub fn quota(&self) -> &ForwardingQuotaOwnership {
        &self.quota
    }

    /// Forwarding plans are never eligible for atomic transaction planning.
    pub const fn can_plan_as_atomic_transaction(&self) -> bool {
        false
    }

    /// Explicitly refuses any attempt to plan this forwarding route as an
    /// atomic transaction.
    pub fn require_atomic_transaction_eligibility(&self) -> Result<(), ForwardingPlacementError> {
        Err(match self.topology {
            ForwardingTopology::CrossPlacement => {
                ForwardingPlacementError::CrossPlacementAtomicityUnsupported
            }
            ForwardingTopology::SamePlacement => {
                ForwardingPlacementError::ForwardingAtomicityUnsupported
            }
        })
    }

    /// Derives the canonical idempotency key for a source outbox obligation
    /// committed under this plan's exact source placement and generation.
    pub fn operation_id(
        &self,
        obligation_sequence: SequenceNumber,
    ) -> Result<ForwardingOperationId, ForwardingCompletionError> {
        ForwardingOperationId::new(self.source.authority().clone(), obligation_sequence)
    }

    /// Evaluates an observed destination delivery outcome against a pending
    /// source obligation committed under this plan.
    ///
    /// Missing, ambiguous, retryable-refused, or terminal-refused outcomes
    /// never authorize source completion; mismatched, cross-placement, or
    /// stale-generation acknowledgements are deterministically refused.
    pub fn evaluate_source_completion(
        &self,
        expected_operation: &ForwardingOperationId,
        outcome: &DestinationDeliveryOutcome,
    ) -> Result<SourceCompletionDecision, ForwardingCompletionError> {
        verify_expected_operation(self.source.authority(), expected_operation)?;
        match outcome {
            DestinationDeliveryOutcome::MissingAcknowledgement
            | DestinationDeliveryOutcome::Ambiguous
            | DestinationDeliveryOutcome::RetryableRefusal(_) => {
                Ok(SourceCompletionDecision::RetainPendingForRetry)
            }
            DestinationDeliveryOutcome::TerminalRefusal(reason) => Ok(
                SourceCompletionDecision::RetainForTerminalDisposition(*reason),
            ),
            DestinationDeliveryOutcome::Acknowledged(ack) => self
                .verify_destination_acknowledgement(expected_operation, ack)
                .map(|verified| SourceCompletionDecision::Complete(Box::new(verified))),
        }
    }

    /// Verifies that `ack` is an exact, consistent destination commit
    /// acknowledgement authorizing source completion and source outbox quota
    /// release for `expected_operation`.
    pub fn verify_destination_acknowledgement(
        &self,
        expected_operation: &ForwardingOperationId,
        ack: &DestinationAcknowledgement,
    ) -> Result<VerifiedSourceCompletion, ForwardingCompletionError> {
        verify_expected_operation(self.source.authority(), expected_operation)?;
        if ack.operation_id().source_authority().placement() != self.source.placement() {
            return Err(ForwardingCompletionError::SourcePlacementMismatch);
        }
        if ack.operation_id().source_authority() != self.source.authority() {
            return Err(ForwardingCompletionError::SourceAuthorityMismatch);
        }
        if ack.operation_id().obligation_sequence() != expected_operation.obligation_sequence() {
            return Err(ForwardingCompletionError::OperationIdMismatch);
        }
        if ack.destination_authority().placement() != self.destination.placement() {
            return Err(ForwardingCompletionError::DestinationPlacementMismatch);
        }
        if ack.destination_authority() != self.destination.authority() {
            return Err(ForwardingCompletionError::DestinationAuthorityMismatch);
        }
        if ack.destination_term() == 0 || ack.destination_commit_index() == 0 {
            return Err(ForwardingCompletionError::MissingCommitEvidence);
        }
        verify_effect_matches_destination(self.destination.role(), ack.effect())?;
        verify_status_and_quota_charge(ack.status(), ack.quota_charge())?;

        Ok(VerifiedSourceCompletion::new(
            expected_operation.clone(),
            self.quota.source().owner().clone(),
            self.quota.destination().owner().clone(),
            DestinationCommitProof {
                term: ack.destination_term(),
                commit_index: ack.destination_commit_index(),
                effect: ack.effect(),
            },
            ack.status(),
        ))
    }
}

/// Deterministic refusals and infrastructure faults produced while resolving
/// or planning forwarding placement and atomic-scope eligibility.
///
/// Verified catalog/metadata corruption and storage I/O failures are isolated
/// in [`Self::Fault`] so callers keep them strictly separate from clean
/// routing, staleness, scope, or atomicity refusals.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum ForwardingPlacementError {
    #[error("forwarding source and destination must belong to the same canonical namespace")]
    WrongNamespace,
    #[error("forwarding {side:?} authority belongs to a different immutable placement group")]
    PlacementMismatch { side: ForwardingSide },
    #[error("cross-placement requests cannot be planned as an atomic transaction")]
    CrossPlacementAtomicityUnsupported,
    #[error(
        "forwarding obligations require durable outbox and idempotent delivery, not atomic commit"
    )]
    ForwardingAtomicityUnsupported,
    #[error("atomic transaction scope requires at least one retained authority")]
    EmptyAtomicScope,
    #[error("forwarding {side:?} cannot use a dead-letter shadow alias as explicit authority")]
    ShadowAlias { side: ForwardingSide },
    #[error("forwarding {side:?} target path is not a valid canonical owner path")]
    InvalidTargetPath { side: ForwardingSide },
    #[error("forwarding {side:?} authority target path does not match the requested target")]
    TargetPathMismatch { side: ForwardingSide },
    #[error("forwarding {side:?} has kind {found:?}, expected {expected:?}")]
    WrongEntityKind {
        side: ForwardingSide,
        expected: EntityBindingKind,
        found: EntityBindingKind,
    },
    #[error("entity kind {found:?} cannot be a direct forwarding destination")]
    IneligibleDestinationKind { found: EntityBindingKind },
    #[error("forwarding cannot target the same entity or a subscription's own parent topic")]
    SelfForwarding,
    #[error("forwarding hop count {hops} reached the maximum chain limit of {maximum}")]
    HopLimitExceeded { hops: u8, maximum: u8 },
    #[error("retained forwarding {side:?} authority is stale for the live entity incarnation")]
    StaleAuthority { side: ForwardingSide },
    #[error("forwarding {side:?} entity profile is outside the supported ordinary scope")]
    UnsupportedProfile { side: ForwardingSide },
    #[error("forwarding {side:?} profile metadata is invalid: {reason}")]
    InvalidProfile {
        side: ForwardingSide,
        reason: &'static str,
    },
    #[error("atomic transaction AMQP content is malformed: {source}")]
    InvalidAmqp {
        #[source]
        source: BrokerError,
    },
    #[error("forwarding placement infrastructure fault on {side:?}: {source}")]
    Fault {
        side: ForwardingSide,
        #[source]
        source: BrokerError,
    },
}

impl ForwardingPlacementError {
    /// Converts a same-group [`TransactionPlacementError`] into a side-scoped
    /// [`ForwardingPlacementError`].
    pub fn from_side(side: ForwardingSide, error: TransactionPlacementError) -> Self {
        match error {
            TransactionPlacementError::WrongNamespace => Self::WrongNamespace,
            TransactionPlacementError::PlacementMismatch => Self::PlacementMismatch { side },
            TransactionPlacementError::ShadowAlias => Self::ShadowAlias { side },
            TransactionPlacementError::InvalidTargetPath => Self::InvalidTargetPath { side },
            TransactionPlacementError::TargetPathMismatch => Self::TargetPathMismatch { side },
            TransactionPlacementError::WrongEntityKind { expected, found } => {
                if side == ForwardingSide::Destination && found == EntityBindingKind::Subscription {
                    Self::IneligibleDestinationKind { found }
                } else {
                    Self::WrongEntityKind {
                        side,
                        expected,
                        found,
                    }
                }
            }
            TransactionPlacementError::StaleAuthority => Self::StaleAuthority { side },
            TransactionPlacementError::UnsupportedProfile => Self::UnsupportedProfile { side },
            TransactionPlacementError::Fault(source) => Self::Fault { side, source },
        }
    }

    /// Returns `true` when this error represents verified catalog/metadata
    /// corruption or a storage I/O failure rather than a clean routing,
    /// staleness, scope, or atomicity refusal.
    pub const fn is_infrastructure_fault(&self) -> bool {
        matches!(self, Self::Fault { .. })
    }

    /// Returns `true` for deterministic scope, staleness, profile, or
    /// atomicity refusals that do not indicate metadata corruption or storage
    /// faults.
    pub const fn is_clean_refusal(&self) -> bool {
        !self.is_infrastructure_fault()
    }

    /// Returns `true` specifically when the request was refused because it
    /// demanded cross-placement atomic execution.
    pub const fn is_cross_placement_atomicity_refusal(&self) -> bool {
        matches!(self, Self::CrossPlacementAtomicityUnsupported)
    }

    /// Maps a clean refusal or infrastructure fault onto its canonical
    /// [`BrokerError`] representation without conflating corruption with
    /// ordinary staleness or profile/atomicity refusal.
    pub fn into_broker_error(self) -> BrokerError {
        match self {
            Self::WrongNamespace
            | Self::PlacementMismatch { .. }
            | Self::EmptyAtomicScope
            | Self::InvalidTargetPath { .. }
            | Self::TargetPathMismatch { .. }
            | Self::WrongEntityKind { .. }
            | Self::SelfForwarding
            | Self::HopLimitExceeded { .. }
            | Self::InvalidProfile { .. } => BrokerError::InvalidEntityBinding,
            Self::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            } => BrokerError::SubscriptionSendNotAllowed,
            Self::IneligibleDestinationKind { .. } => BrokerError::InvalidEntityBinding,
            Self::ShadowAlias { .. } => BrokerError::DeadLetterQueueIsReserved,
            Self::StaleAuthority { .. } => BrokerError::StaleEntityBinding,
            Self::UnsupportedProfile { .. }
            | Self::CrossPlacementAtomicityUnsupported
            | Self::ForwardingAtomicityUnsupported => BrokerError::TransactionUnsupportedProfile,
            Self::InvalidAmqp { source } | Self::Fault { source, .. } => source,
        }
    }
}

/// Strictly validates that an explicit set of retained authorities belongs to
/// one single immutable [`TransactionPlacement`] before planning an atomic
/// [`super::PlacementGroupTransaction`].
///
/// Any cross-placement authority (same namespace, different group fingerprint)
/// is strictly refused with
/// [`ForwardingPlacementError::CrossPlacementAtomicityUnsupported`] before any
/// store I/O or staging; foreign namespaces refuse with
/// [`ForwardingPlacementError::WrongNamespace`].
pub fn require_same_placement_atomic_scope(
    placement: &TransactionPlacement,
    authorities: &[&PlacementBoundAuthority],
) -> Result<(), ForwardingPlacementError> {
    if authorities.is_empty() {
        return Err(ForwardingPlacementError::EmptyAtomicScope);
    }
    for authority in authorities {
        if authority.namespace() != placement.namespace() {
            return Err(ForwardingPlacementError::WrongNamespace);
        }
        if authority.placement().fingerprint() != placement.fingerprint() {
            return Err(ForwardingPlacementError::CrossPlacementAtomicityUnsupported);
        }
        if authority.is_shadow() {
            return Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Source,
            });
        }
        if authority.generation() == 0 {
            return Err(ForwardingPlacementError::StaleAuthority {
                side: ForwardingSide::Source,
            });
        }
    }
    Ok(())
}

/// Rejects any AMQP message carrying forwarding, transfer-destination, via,
/// partitioning, scheduling, or session annotations from being planned inside
/// an atomic transaction, reusing the landed #39 AMQP scope guard.
pub fn reject_forwarding_in_atomic_transaction_amqp(
    bytes: &[u8],
) -> Result<(), ForwardingPlacementError> {
    match validate_transaction_amqp_bytes(bytes) {
        Ok(()) => Ok(()),
        Err(TransactionError::UnsupportedAmqp { .. }) => {
            Err(ForwardingPlacementError::ForwardingAtomicityUnsupported)
        }
        Err(TransactionError::Operation { source, .. }) | Err(TransactionError::Owner(source)) => {
            Err(ForwardingPlacementError::InvalidAmqp { source })
        }
        Err(_) => Err(ForwardingPlacementError::ForwardingAtomicityUnsupported),
    }
}

/// Plans a forwarding request across two immutable placement stores (which may
/// be distinct placement groups sharing one canonical namespace).
///
/// Runs all zero-I/O scope, namespace, atomicity, authority-shape, and
/// self-forwarding checks BEFORE touching either store. Never reads `Clock`
/// and never writes to storage.
pub fn plan_cross_placement_forwarding<S1: StateStore, S2: StateStore>(
    source_machine: &StateMachine<S1>,
    source_placement: &TransactionPlacement,
    destination_machine: &StateMachine<S2>,
    destination_placement: &TransactionPlacement,
    request: &ForwardingRequest,
) -> Result<ForwardingPlan, ForwardingPlacementError> {
    preflight_forwarding_request(source_placement, destination_placement, request)?;
    let source = source_machine.resolve_forwarding_source(
        source_placement,
        request.source(),
        request.source_role(),
    )?;
    let destination = destination_machine.resolve_forwarding_destination(
        destination_placement,
        request.destination(),
        request.destination_role(),
    )?;
    ForwardingPlan::from_resolved(source, destination, request.atomicity())
}

impl<S: StateStore> StateMachine<S> {
    /// Read-only validation of an explicit forwarding source within one
    /// immutable source placement without reading `Clock` or writing.
    pub fn resolve_forwarding_source(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
        role: ForwardingSourceRole,
    ) -> Result<ResolvedForwardingSource, ForwardingPlacementError> {
        authority
            .require_placement(placement)
            .map_err(|error| ForwardingPlacementError::from_side(ForwardingSide::Source, error))?;
        validate_source_authority_shape(authority, role)?;

        match role {
            ForwardingSourceRole::Queue | ForwardingSourceRole::QueueDeadLetter => {
                let resolved: ResolvedQueueTarget = self
                    .resolve_transaction_queue(placement, authority)
                    .map_err(|error| {
                        ForwardingPlacementError::from_side(ForwardingSide::Source, error)
                    })?;
                Ok(ResolvedForwardingSource {
                    role,
                    authority: resolved.authority().clone(),
                    parent_topic: None,
                    dead_letter_shadow: Some(resolved.dead_letter_shadow().clone()),
                    max_message_bytes: resolved.config().max_message_bytes,
                })
            }
            ForwardingSourceRole::TopicTransfer => {
                let resolved: ResolvedTopicTarget = self
                    .resolve_transaction_topic(placement, authority)
                    .map_err(|error| {
                        ForwardingPlacementError::from_side(ForwardingSide::Source, error)
                    })?;
                Ok(ResolvedForwardingSource {
                    role,
                    authority: resolved.authority().clone(),
                    parent_topic: None,
                    dead_letter_shadow: None,
                    max_message_bytes: resolved.config().max_message_bytes,
                })
            }
            ForwardingSourceRole::Subscription | ForwardingSourceRole::SubscriptionDeadLetter => {
                let resolved: ResolvedSubscriptionTarget = self
                    .resolve_transaction_subscription(placement, authority)
                    .map_err(|error| {
                        ForwardingPlacementError::from_side(ForwardingSide::Source, error)
                    })?;
                Ok(ResolvedForwardingSource {
                    role,
                    authority: resolved.authority().clone(),
                    parent_topic: Some(resolved.parent().clone()),
                    dead_letter_shadow: Some(resolved.dead_letter_shadow().clone()),
                    max_message_bytes: resolved.topic_config().max_message_bytes,
                })
            }
        }
    }

    /// Read-only validation of an explicit forwarding destination within one
    /// immutable destination placement without reading `Clock` or writing.
    pub fn resolve_forwarding_destination(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
        role: ForwardingDestinationRole,
    ) -> Result<ResolvedForwardingDestination, ForwardingPlacementError> {
        authority.require_placement(placement).map_err(|error| {
            ForwardingPlacementError::from_side(ForwardingSide::Destination, error)
        })?;
        validate_destination_authority_shape(authority, role)?;

        match role {
            ForwardingDestinationRole::Queue => {
                let resolved: ResolvedQueueTarget = self
                    .resolve_transaction_queue(placement, authority)
                    .map_err(|error| {
                        ForwardingPlacementError::from_side(ForwardingSide::Destination, error)
                    })?;
                Ok(ResolvedForwardingDestination {
                    role,
                    authority: resolved.authority().clone(),
                    max_message_bytes: resolved.config().max_message_bytes,
                    subscription_count: None,
                })
            }
            ForwardingDestinationRole::Topic => {
                let resolved: ResolvedTopicTarget = self
                    .resolve_transaction_topic(placement, authority)
                    .map_err(|error| {
                        ForwardingPlacementError::from_side(ForwardingSide::Destination, error)
                    })?;
                Ok(ResolvedForwardingDestination {
                    role,
                    authority: resolved.authority().clone(),
                    max_message_bytes: resolved.config().max_message_bytes,
                    subscription_count: Some(resolved.subscriptions().len()),
                })
            }
        }
    }

    /// Read-only planning of a same-placement forwarding request without
    /// reading `Clock` or writing.
    pub fn plan_same_placement_forwarding(
        &self,
        placement: &TransactionPlacement,
        request: &ForwardingRequest,
    ) -> Result<ForwardingPlan, ForwardingPlacementError> {
        plan_cross_placement_forwarding(self, placement, self, placement, request)
    }
}

fn preflight_forwarding_request(
    source_placement: &TransactionPlacement,
    destination_placement: &TransactionPlacement,
    request: &ForwardingRequest,
) -> Result<ForwardingTopology, ForwardingPlacementError> {
    request
        .source()
        .require_placement(source_placement)
        .map_err(|error| ForwardingPlacementError::from_side(ForwardingSide::Source, error))?;
    request
        .destination()
        .require_placement(destination_placement)
        .map_err(|error| ForwardingPlacementError::from_side(ForwardingSide::Destination, error))?;
    classify_pair_and_enforce_invariants(
        request.source_role(),
        request.source(),
        None,
        request.destination_role(),
        request.destination(),
        request.atomicity(),
    )
}

fn classify_pair_and_enforce_invariants(
    source_role: ForwardingSourceRole,
    source: &PlacementBoundAuthority,
    resolved_parent_topic: Option<&PlacementBoundAuthority>,
    destination_role: ForwardingDestinationRole,
    destination: &PlacementBoundAuthority,
    atomicity: ForwardingAtomicityRequirement,
) -> Result<ForwardingTopology, ForwardingPlacementError> {
    if source.namespace() != destination.namespace() {
        return Err(ForwardingPlacementError::WrongNamespace);
    }
    let topology = if source.placement().fingerprint() == destination.placement().fingerprint() {
        ForwardingTopology::SamePlacement
    } else {
        ForwardingTopology::CrossPlacement
    };

    if atomicity == ForwardingAtomicityRequirement::AtomicCommit {
        return Err(match topology {
            ForwardingTopology::CrossPlacement => {
                ForwardingPlacementError::CrossPlacementAtomicityUnsupported
            }
            ForwardingTopology::SamePlacement => {
                ForwardingPlacementError::ForwardingAtomicityUnsupported
            }
        });
    }

    validate_source_authority_shape(source, source_role)?;
    validate_destination_authority_shape(destination, destination_role)?;

    if topology == ForwardingTopology::SamePlacement {
        if source.owner() == destination.owner() {
            return Err(ForwardingPlacementError::SelfForwarding);
        }
        if let Some(parent) = resolved_parent_topic
            && parent.owner() == destination.owner()
        {
            return Err(ForwardingPlacementError::SelfForwarding);
        }
        if matches!(
            source_role,
            ForwardingSourceRole::Subscription | ForwardingSourceRole::SubscriptionDeadLetter
        ) && let Some((parent_topic, _)) = parse_canonical_subscription_path(source.owner())
            && &parent_topic == destination.owner()
        {
            return Err(ForwardingPlacementError::SelfForwarding);
        }
    }

    Ok(topology)
}

fn validate_source_authority_shape(
    authority: &PlacementBoundAuthority,
    role: ForwardingSourceRole,
) -> Result<(), ForwardingPlacementError> {
    if authority.is_shadow() {
        return Err(ForwardingPlacementError::ShadowAlias {
            side: ForwardingSide::Source,
        });
    }
    if authority.generation() == 0 {
        return Err(ForwardingPlacementError::StaleAuthority {
            side: ForwardingSide::Source,
        });
    }
    let expected = role.expected_kind();
    if authority.kind() != expected {
        return Err(ForwardingPlacementError::WrongEntityKind {
            side: ForwardingSide::Source,
            expected,
            found: authority.kind(),
        });
    }
    role.validate_target_path(authority.target())
}

fn validate_destination_authority_shape(
    authority: &PlacementBoundAuthority,
    role: ForwardingDestinationRole,
) -> Result<(), ForwardingPlacementError> {
    if authority.is_shadow() {
        return Err(ForwardingPlacementError::ShadowAlias {
            side: ForwardingSide::Destination,
        });
    }
    if authority.generation() == 0 {
        return Err(ForwardingPlacementError::StaleAuthority {
            side: ForwardingSide::Destination,
        });
    }
    if authority.kind() == EntityBindingKind::Subscription {
        return Err(ForwardingPlacementError::IneligibleDestinationKind {
            found: EntityBindingKind::Subscription,
        });
    }
    let expected = role.expected_kind();
    if authority.kind() != expected {
        return Err(ForwardingPlacementError::WrongEntityKind {
            side: ForwardingSide::Destination,
            expected,
            found: authority.kind(),
        });
    }
    role.validate_target_path(authority.target())
}

fn validate_inherited_parent_topic(
    subscription: &PlacementBoundAuthority,
    parent: &PlacementBoundAuthority,
) -> Result<(), ForwardingPlacementError> {
    parent
        .require_placement(subscription.placement())
        .map_err(|error| ForwardingPlacementError::from_side(ForwardingSide::Source, error))?;
    if parent.is_shadow() {
        return Err(ForwardingPlacementError::ShadowAlias {
            side: ForwardingSide::Source,
        });
    }
    if parent.generation() == 0 {
        return Err(ForwardingPlacementError::StaleAuthority {
            side: ForwardingSide::Source,
        });
    }
    if parent.kind() != EntityBindingKind::Topic {
        return Err(ForwardingPlacementError::WrongEntityKind {
            side: ForwardingSide::Source,
            expected: EntityBindingKind::Topic,
            found: parent.kind(),
        });
    }
    let Some((expected_parent, _)) = parse_canonical_subscription_path(subscription.target())
    else {
        return Err(ForwardingPlacementError::InvalidTargetPath {
            side: ForwardingSide::Source,
        });
    };
    if parent.target() != &expected_parent || parent.owner() != &expected_parent {
        return Err(ForwardingPlacementError::TargetPathMismatch {
            side: ForwardingSide::Source,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Command, CommandKind, NamespaceName, QueueConfig, SubscriptionConfig, SubscriptionName,
        Timestamp, TopicConfig,
    };
    use storage::MemoryStore;

    fn ns(value: &str) -> NamespaceName {
        NamespaceName::new(value).expect("valid namespace")
    }

    fn path(value: &str) -> EntityPath {
        EntityPath::new(value).expect("valid path")
    }

    fn machine_with_queue(
        namespace: &NamespaceName,
        queue: &EntityPath,
        max_message_bytes: usize,
    ) -> (StateMachine<MemoryStore>, EntityBinding) {
        let machine = StateMachine::new(MemoryStore::default());
        machine
            .apply(&Command::new(
                namespace.clone(),
                queue.clone(),
                Timestamp::from_millis(1),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        max_message_bytes,
                        ..QueueConfig::default()
                    },
                },
            ))
            .expect("create queue");
        let binding = machine.bind_entity(namespace, queue).expect("bind queue");
        (machine, binding)
    }

    #[test]
    fn destination_role_rejects_subscriptions_and_shadow_aliases() {
        assert_eq!(
            ForwardingDestinationRole::from_binding_kind(EntityBindingKind::Queue),
            Ok(ForwardingDestinationRole::Queue)
        );
        assert_eq!(
            ForwardingDestinationRole::from_binding_kind(EntityBindingKind::Topic),
            Ok(ForwardingDestinationRole::Topic)
        );
        assert_eq!(
            ForwardingDestinationRole::from_binding_kind(EntityBindingKind::Subscription),
            Err(ForwardingPlacementError::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            })
        );

        let queue = path("orders");
        let topic = path("events");
        let sub = topic
            .subscription(&SubscriptionName::new("audit").expect("sub"))
            .expect("sub path");
        let shadow = queue.dead_letter_queue().expect("shadow");
        assert_eq!(
            ForwardingDestinationRole::Queue.validate_target_path(&shadow),
            Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Destination,
            })
        );
        assert_eq!(
            ForwardingDestinationRole::Queue.validate_target_path(&sub),
            Err(ForwardingPlacementError::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            })
        );
        assert_eq!(
            ForwardingDestinationRole::Topic.validate_target_path(&sub),
            Err(ForwardingPlacementError::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            })
        );
    }

    #[test]
    fn cross_placement_atomic_request_is_strictly_refused() {
        let tenant = ns("tenant");
        let p1 = TransactionPlacement::new(tenant.clone(), [0x11; 32]);
        let p2 = TransactionPlacement::new(tenant.clone(), [0x22; 32]);
        let (m1, b1) = machine_with_queue(&tenant, &path("src"), 4_096);
        let (m2, b2) = machine_with_queue(&tenant, &path("dst"), 4_096);
        let src = p1.bind_authority(b1).expect("src");
        let dst = p2.bind_authority(b2).expect("dst");

        let atomic_req = ForwardingRequest::new(
            ForwardingSourceRole::Queue,
            src.clone(),
            ForwardingDestinationRole::Queue,
            dst.clone(),
            ForwardingAtomicityRequirement::AtomicCommit,
        );
        let err = plan_cross_placement_forwarding(&m1, &p1, &m2, &p2, &atomic_req).unwrap_err();
        assert_eq!(
            err,
            ForwardingPlacementError::CrossPlacementAtomicityUnsupported
        );
        assert!(err.is_cross_placement_atomicity_refusal());
        assert!(err.is_clean_refusal());
        assert!(!err.is_infrastructure_fault());

        assert_eq!(
            require_same_placement_atomic_scope(&p1, &[&src, &dst]),
            Err(ForwardingPlacementError::CrossPlacementAtomicityUnsupported)
        );
        assert_eq!(require_same_placement_atomic_scope(&p1, &[&src]), Ok(()));
    }

    #[test]
    fn quota_accounting_enforces_owner_isolation_and_zero_charge_duplicates() {
        let tenant = ns("tenant");
        let p1 = TransactionPlacement::new(tenant.clone(), [0x11; 32]);
        let p2 = TransactionPlacement::new(tenant.clone(), [0x22; 32]);
        let (m1, b1) = machine_with_queue(&tenant, &path("src"), 8_192);
        let (m2, b2) = machine_with_queue(&tenant, &path("dst"), 4_096);
        let req = ForwardingRequest::new(
            ForwardingSourceRole::Queue,
            p1.bind_authority(b1).expect("src"),
            ForwardingDestinationRole::Queue,
            p2.bind_authority(b2).expect("dst"),
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        );
        let plan = plan_cross_placement_forwarding(&m1, &p1, &m2, &p2, &req).expect("plan");
        assert_eq!(plan.topology(), ForwardingTopology::CrossPlacement);
        assert_eq!(
            plan.guarantee(),
            ForwardingDeliveryGuarantee::AtLeastOnceIdempotent
        );
        assert!(plan.quota().has_asymmetric_message_size_limits());
        assert_eq!(plan.quota().effective_max_message_bytes(), 4_096);

        let op_id = plan.operation_id(SequenceNumber::new(1)).expect("op_id");
        let op_id_2 = plan.operation_id(SequenceNumber::new(2)).expect("op_id_2");
        let src_account =
            ForwardingQuotaAccount::new(plan.quota().source().owner().clone(), Some(768))
                .expect("src account");
        let dst_account =
            ForwardingQuotaAccount::new(plan.quota().destination().owner().clone(), Some(512))
                .expect("dst account");

        // Cross-side billing is strictly refused.
        assert_eq!(
            dst_account.admit_source_outbox(&plan, &op_id, 100, 128),
            Err(ForwardingQuotaError::WrongSide {
                expected: ForwardingSide::Source,
                found: ForwardingSide::Destination,
            })
        );
        assert_eq!(
            src_account.admit_destination_delivery(&plan, &op_id, 100, 128),
            Err(ForwardingQuotaError::WrongSide {
                expected: ForwardingSide::Destination,
                found: ForwardingSide::Source,
            })
        );

        // Source admits two concurrent obligations (op 1 = 300B, op 2 = 400B).
        let src_one = src_account
            .admit_source_outbox(&plan, &op_id, 100, 300)
            .expect("source commit 1");
        let src_two = src_one
            .admit_source_outbox(&plan, &op_id_2, 100, 400)
            .expect("source commit 2");
        assert_eq!(src_two.committed_bytes(), 700);
        assert_eq!(src_two.active_obligations(), 2);

        // Destination admits op 1 once to full limit; duplicate retry of op 1 succeeds
        // with zero additional charge even at full limit.
        let (dst_full, status1, charge1) = dst_account
            .admit_destination_delivery(&plan, &op_id, 100, 512)
            .expect("first dest commit");
        assert_eq!(status1, DestinationDeliveryStatus::FirstCommit);
        assert_eq!(charge1, DestinationQuotaCharge::ChargedOnce { bytes: 512 });

        let (dst_dup, status2, charge2) = dst_full
            .admit_destination_delivery(&plan, &op_id, 100, 512)
            .expect("duplicate succeeds at full limit");
        assert_eq!(
            status2,
            DestinationDeliveryStatus::DuplicateAlreadyCommitted
        );
        assert_eq!(charge2, DestinationQuotaCharge::ZeroDuplicate);
        assert_eq!(dst_dup, dst_full);

        // Verified duplicate ack completes op 1 (releasing 300B), and a second completion
        // of op 1 fails cleanly without touching op 2's 400B obligation.
        let ack = DestinationAcknowledgement::duplicate_commit(
            op_id.clone(),
            plan.destination().authority().clone(),
            DestinationCommitProof {
                term: 3,
                commit_index: 9,
                effect: DestinationCommitEffect::QueueEnqueued {
                    sequence: SequenceNumber::new(1),
                },
            },
        )
        .expect("dup ack");
        let SourceCompletionDecision::Complete(verified) = plan
            .evaluate_source_completion(&op_id, &DestinationDeliveryOutcome::acknowledged(ack))
            .expect("verify")
        else {
            panic!("expected verified completion");
        };
        let src_after_op1 = src_two
            .release_source_outbox(&verified)
            .expect("release op 1");
        assert_eq!(src_after_op1.committed_bytes(), 400);
        assert_eq!(src_after_op1.active_obligations(), 1);
        assert_eq!(
            src_after_op1.release_source_outbox(&verified),
            Err(ForwardingQuotaError::ObligationNotPending {
                sequence: SequenceNumber::new(1),
            })
        );
        assert_eq!(src_after_op1.committed_bytes(), 400);
        assert_eq!(src_after_op1.active_obligations(), 1);

        // Hop limit ceiling bounds transitive cycles.
        assert_eq!(check_forwarding_hop_count(0), Ok(1));
        assert_eq!(
            check_forwarding_hop_count(MAX_FORWARDING_HOPS - 1),
            Ok(MAX_FORWARDING_HOPS)
        );
        assert_eq!(
            check_forwarding_hop_count(MAX_FORWARDING_HOPS),
            Err(ForwardingPlacementError::HopLimitExceeded {
                hops: MAX_FORWARDING_HOPS,
                maximum: MAX_FORWARDING_HOPS,
            })
        );
    }

    #[test]
    fn from_verified_profile_enforces_subscription_parent_inheritance() {
        let tenant = ns("tenant");
        let placement = TransactionPlacement::new(tenant.clone(), [0x44; 32]);
        let machine = StateMachine::new(MemoryStore::default());
        let topic = path("events");
        let other_topic = path("other");
        let sub_name = SubscriptionName::new("audit").expect("sub");
        let sub_path = topic.subscription(&sub_name).expect("sub path");

        for t in [&topic, &other_topic] {
            machine
                .apply(&Command::new(
                    tenant.clone(),
                    t.clone(),
                    Timestamp::from_millis(1),
                    CommandKind::CreateTopic {
                        config: TopicConfig::default(),
                    },
                ))
                .expect("create topic");
        }
        machine
            .apply(&Command::new(
                tenant.clone(),
                topic.clone(),
                Timestamp::from_millis(2),
                CommandKind::CreateSubscription {
                    name: sub_name,
                    config: SubscriptionConfig::default(),
                },
            ))
            .expect("create sub");

        let sub_auth = placement
            .bind_authority(machine.bind_entity(&tenant, &sub_path).expect("bind sub"))
            .expect("sub auth");
        let parent_auth = placement
            .bind_authority(machine.bind_entity(&tenant, &topic).expect("bind topic"))
            .expect("parent auth");
        let wrong_parent_auth = placement
            .bind_authority(
                machine
                    .bind_entity(&tenant, &other_topic)
                    .expect("bind other"),
            )
            .expect("wrong parent auth");

        assert!(matches!(
            ResolvedForwardingSource::from_verified_profile(
                ForwardingSourceRole::Subscription,
                sub_auth.clone(),
                None,
                4_096,
            ),
            Err(ForwardingPlacementError::InvalidProfile {
                side: ForwardingSide::Source,
                ..
            })
        ));
        assert_eq!(
            ResolvedForwardingSource::from_verified_profile(
                ForwardingSourceRole::Subscription,
                sub_auth.clone(),
                Some(wrong_parent_auth),
                4_096,
            ),
            Err(ForwardingPlacementError::TargetPathMismatch {
                side: ForwardingSide::Source,
            })
        );
        let resolved = ResolvedForwardingSource::from_verified_profile(
            ForwardingSourceRole::Subscription,
            sub_auth,
            Some(parent_auth),
            4_096,
        )
        .expect("valid subscription source");
        assert_eq!(resolved.max_message_bytes(), 4_096);
    }
}
