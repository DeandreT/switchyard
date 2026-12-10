//! Source/destination quota ownership, pure quota accounting transitions, and
//! acknowledged-destination completion verification for forwarding (#40 / #513).

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::{EntityBinding, EntityBindingKind, EntityPath, NamespaceName, SequenceNumber};

use super::{
    ForwardingDestinationRole, ForwardingPlan, ForwardingSide, PlacementBoundAuthority,
    TransactionPlacement,
};

/// When the source owner charges its outbox custody quota.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum SourceOutboxChargeRule {
    /// Charged atomically when the source operation commits its durable outbox
    /// obligation; refused or aborted operations leave zero source change and
    /// zero source charge.
    AtomicWithSourceCommit,
}

/// When the source owner may release its retained outbox obligation and quota.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum SourceOutboxReleaseRule {
    /// Retained across restarts, retries, destination refusals, and missing or
    /// ambiguous replies; released only on a verified destination
    /// acknowledgement matching the exact obligation and destination authority.
    OnlyAfterVerifiedDestinationAcknowledgement,
}

/// When the destination owner charges its own retained quota.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DestinationChargeRule {
    /// Checked and charged exclusively by the destination owner upon first
    /// durable delivery commit.
    AtFirstDestinationCommitOnly,
}

/// Quota treatment for duplicate/retried presentations of an already-committed
/// forwarding operation at the destination owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DuplicateDeliveryQuotaRule {
    /// Duplicate delivery creates no second destination effect and adds zero
    /// destination quota charge, even if the destination is currently at limit.
    ZeroSecondEffectAndZeroSecondCharge,
}

/// Canonical quota owner scope binding accounting strictly to one forwarding
/// side, one immutable placement, and one retained entity incarnation.
///
/// Deliberately has no `Serialize` or `Deserialize` implementation: placement
/// scope is never accepted from caller metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingQuotaOwner {
    side: ForwardingSide,
    authority: PlacementBoundAuthority,
    parent_topic: Option<PlacementBoundAuthority>,
}

impl ForwardingQuotaOwner {
    pub(super) fn new(
        side: ForwardingSide,
        authority: PlacementBoundAuthority,
        parent_topic: Option<PlacementBoundAuthority>,
    ) -> Self {
        Self {
            side,
            authority,
            parent_topic,
        }
    }

    pub const fn side(&self) -> ForwardingSide {
        self.side
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn parent_topic(&self) -> Option<&PlacementBoundAuthority> {
        self.parent_topic.as_ref()
    }

    pub fn namespace(&self) -> &NamespaceName {
        self.authority.namespace()
    }

    pub fn owner_path(&self) -> &EntityPath {
        self.authority.owner()
    }

    pub fn kind(&self) -> EntityBindingKind {
        self.authority.kind()
    }

    pub fn generation(&self) -> u64 {
        self.authority.generation()
    }

    /// Verifies exact ownership agreement (side, immutable placement, entity
    /// binding including generation, and inherited parent topic if any).
    pub fn require_match(&self, expected: &Self) -> Result<(), ForwardingQuotaError> {
        if self.side != expected.side {
            return Err(ForwardingQuotaError::WrongSide {
                expected: expected.side,
                found: self.side,
            });
        }
        if self != expected {
            return Err(ForwardingQuotaError::OwnerMismatch {
                side: expected.side,
            });
        }
        Ok(())
    }
}

/// Source-side admission and outbox quota ownership contract (#513 / #514).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceQuotaOwnership {
    owner: ForwardingQuotaOwner,
    max_message_bytes: usize,
}

impl SourceQuotaOwnership {
    pub fn owner(&self) -> &ForwardingQuotaOwner {
        &self.owner
    }

    pub const fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    pub const fn admitted_by(&self) -> ForwardingSide {
        ForwardingSide::Source
    }

    pub const fn charges_destination_quota(&self) -> bool {
        false
    }

    pub const fn reserves_destination_capacity(&self) -> bool {
        false
    }

    pub const fn charge_rule(&self) -> SourceOutboxChargeRule {
        SourceOutboxChargeRule::AtomicWithSourceCommit
    }

    pub const fn release_rule(&self) -> SourceOutboxReleaseRule {
        SourceOutboxReleaseRule::OnlyAfterVerifiedDestinationAcknowledgement
    }
}

/// Destination-side admission, idempotency, and quota ownership contract
/// (#513 / #515).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DestinationQuotaOwnership {
    owner: ForwardingQuotaOwner,
    max_message_bytes: usize,
    subscription_count: Option<usize>,
}

impl DestinationQuotaOwnership {
    pub fn owner(&self) -> &ForwardingQuotaOwner {
        &self.owner
    }

    pub const fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    /// Validated candidate subscription count when resolved from a local store
    /// topic graph; `None` for queue destinations or quorum-only summary reads.
    pub const fn subscription_count(&self) -> Option<usize> {
        self.subscription_count
    }

    pub const fn admitted_by(&self) -> ForwardingSide {
        ForwardingSide::Destination
    }

    pub const fn charges_source_quota(&self) -> bool {
        false
    }

    pub const fn charge_rule(&self) -> DestinationChargeRule {
        DestinationChargeRule::AtFirstDestinationCommitOnly
    }

    pub const fn duplicate_rule(&self) -> DuplicateDeliveryQuotaRule {
        DuplicateDeliveryQuotaRule::ZeroSecondEffectAndZeroSecondCharge
    }
}

/// Combined two-sided admission and quota ownership contract for one accepted
/// forwarding route.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingQuotaOwnership {
    source: SourceQuotaOwnership,
    destination: DestinationQuotaOwnership,
}

impl ForwardingQuotaOwnership {
    pub(super) fn new(
        source_owner: ForwardingQuotaOwner,
        source_max_message_bytes: usize,
        destination_owner: ForwardingQuotaOwner,
        destination_max_message_bytes: usize,
        destination_subscription_count: Option<usize>,
    ) -> Self {
        Self {
            source: SourceQuotaOwnership {
                owner: source_owner,
                max_message_bytes: source_max_message_bytes,
            },
            destination: DestinationQuotaOwnership {
                owner: destination_owner,
                max_message_bytes: destination_max_message_bytes,
                subscription_count: destination_subscription_count,
            },
        }
    }

    pub fn source(&self) -> &SourceQuotaOwnership {
        &self.source
    }

    pub fn destination(&self) -> &DestinationQuotaOwnership {
        &self.destination
    }

    /// Tightest per-message byte bound across both autonomous sides.
    ///
    /// Each side still enforces its own limit independently at admission:
    /// source admission checks `source.max_message_bytes()` and destination
    /// delivery checks `destination.max_message_bytes()`.
    pub fn effective_max_message_bytes(&self) -> usize {
        self.source
            .max_message_bytes
            .min(self.destination.max_message_bytes)
    }

    pub const fn has_asymmetric_message_size_limits(&self) -> bool {
        self.source.max_message_bytes != self.destination.max_message_bytes
    }
}

/// Canonical idempotency identity for one committed forwarding obligation.
///
/// Scoped to the immutable source placement, the exact retained source entity
/// incarnation (including generation), and a nonzero monotonic obligation
/// sequence allocated by the source owner at commit (#514). Retries across
/// crashes or lost replies present this exact identity to the destination
/// owner (#515) so duplicates never apply a second effect or charge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingOperationId {
    source_authority: PlacementBoundAuthority,
    obligation_sequence: SequenceNumber,
}

impl ForwardingOperationId {
    pub fn new(
        source_authority: PlacementBoundAuthority,
        obligation_sequence: SequenceNumber,
    ) -> Result<Self, ForwardingCompletionError> {
        if source_authority.is_shadow() || source_authority.generation() == 0 {
            return Err(ForwardingCompletionError::InvalidOperationId);
        }
        if obligation_sequence.as_u64() == 0 {
            return Err(ForwardingCompletionError::InvalidOperationId);
        }
        Ok(Self {
            source_authority,
            obligation_sequence,
        })
    }

    pub fn source_authority(&self) -> &PlacementBoundAuthority {
        &self.source_authority
    }

    pub const fn obligation_sequence(&self) -> SequenceNumber {
        self.obligation_sequence
    }
}

/// Concrete committed effect recorded by the destination owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DestinationCommitEffect {
    /// Message enqueued on the destination queue at `sequence`.
    QueueEnqueued { sequence: SequenceNumber },
    /// Message published to the destination topic at `sequence` with
    /// `copied_subscriptions` committed fanout copies.
    TopicPublished {
        sequence: SequenceNumber,
        copied_subscriptions: usize,
    },
}

impl DestinationCommitEffect {
    pub const fn sequence(self) -> SequenceNumber {
        match self {
            Self::QueueEnqueued { sequence } | Self::TopicPublished { sequence, .. } => sequence,
        }
    }
}

/// Durable destination commit coordinates bundled with the committed effect.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct DestinationCommitProof {
    pub term: u64,
    pub commit_index: u64,
    pub effect: DestinationCommitEffect,
}

/// Whether a committed destination acknowledgement resulted from the first
/// application or an idempotent duplicate/retry hit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DestinationDeliveryStatus {
    /// First durable commit at the destination owner: applies effect once and
    /// charges destination quota once.
    FirstCommit,
    /// Idempotent duplicate/retried presentation of an already-committed
    /// operation: applies no second effect and charges zero additional quota.
    DuplicateAlreadyCommitted,
}

/// Quota charge incurred at the destination owner for a delivery attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DestinationQuotaCharge {
    /// First committed delivery charged `bytes` (> 0) to the destination owner.
    ChargedOnce { bytes: u64 },
    /// Idempotent duplicate hit: zero second destination effect and zero charge.
    ZeroDuplicate,
    /// Refused or uncommitted attempt: zero destination effect and zero charge.
    NoneRefused,
}

/// Authoritative destination commit result defined by the placement contract
/// for source outbox completion (#514 / #515).
///
/// Domain validation checks canonical shape, source/destination placement and
/// incarnation identity, nonzero commit coordinates, effect kind, and
/// single-charge/zero-duplicate consistency; live destination consensus commit
/// authority is supplied by the destination primary in #515.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DestinationAcknowledgement {
    operation_id: ForwardingOperationId,
    destination_authority: PlacementBoundAuthority,
    destination_term: u64,
    destination_commit_index: u64,
    effect: DestinationCommitEffect,
    status: DestinationDeliveryStatus,
    quota_charge: DestinationQuotaCharge,
}

impl DestinationAcknowledgement {
    /// Constructs a validated destination acknowledgement, refusing zero commit
    /// evidence, invalid/shadow destination authority, cross-namespace
    /// authority, effect/kind mismatches, and inconsistent duplicate charges.
    pub fn new(
        operation_id: ForwardingOperationId,
        destination_authority: PlacementBoundAuthority,
        commit: DestinationCommitProof,
        status: DestinationDeliveryStatus,
        quota_charge: DestinationQuotaCharge,
    ) -> Result<Self, ForwardingCompletionError> {
        if destination_authority.is_shadow() || destination_authority.generation() == 0 {
            return Err(ForwardingCompletionError::InvalidDestinationAuthority);
        }
        let destination_role =
            ForwardingDestinationRole::from_binding_kind(destination_authority.kind())
                .map_err(|_| ForwardingCompletionError::InvalidDestinationAuthority)?;
        if operation_id.source_authority().namespace() != destination_authority.namespace() {
            return Err(ForwardingCompletionError::DestinationPlacementMismatch);
        }
        if commit.term == 0 || commit.commit_index == 0 {
            return Err(ForwardingCompletionError::MissingCommitEvidence);
        }
        verify_effect_matches_destination(destination_role, commit.effect)?;
        verify_status_and_quota_charge(status, quota_charge)?;

        Ok(Self {
            operation_id,
            destination_authority,
            destination_term: commit.term,
            destination_commit_index: commit.commit_index,
            effect: commit.effect,
            status,
            quota_charge,
        })
    }

    /// Convenience constructor for a first committed destination delivery.
    pub fn first_commit(
        operation_id: ForwardingOperationId,
        destination_authority: PlacementBoundAuthority,
        commit: DestinationCommitProof,
        charged_bytes: u64,
    ) -> Result<Self, ForwardingCompletionError> {
        Self::new(
            operation_id,
            destination_authority,
            commit,
            DestinationDeliveryStatus::FirstCommit,
            DestinationQuotaCharge::ChargedOnce {
                bytes: charged_bytes,
            },
        )
    }

    /// Convenience constructor for an idempotent duplicate/retried hit with
    /// zero second effect and zero second destination quota charge.
    pub fn duplicate_commit(
        operation_id: ForwardingOperationId,
        destination_authority: PlacementBoundAuthority,
        commit: DestinationCommitProof,
    ) -> Result<Self, ForwardingCompletionError> {
        Self::new(
            operation_id,
            destination_authority,
            commit,
            DestinationDeliveryStatus::DuplicateAlreadyCommitted,
            DestinationQuotaCharge::ZeroDuplicate,
        )
    }

    pub fn operation_id(&self) -> &ForwardingOperationId {
        &self.operation_id
    }

    pub fn destination_authority(&self) -> &PlacementBoundAuthority {
        &self.destination_authority
    }

    pub const fn destination_term(&self) -> u64 {
        self.destination_term
    }

    pub const fn destination_commit_index(&self) -> u64 {
        self.destination_commit_index
    }

    pub const fn effect(&self) -> DestinationCommitEffect {
        self.effect
    }

    pub const fn status(&self) -> DestinationDeliveryStatus {
        self.status
    }

    pub const fn quota_charge(&self) -> DestinationQuotaCharge {
        self.quota_charge
    }
}

/// Retryable destination refusal leaving zero destination effect and zero
/// destination charge; source must retain outbox custody for retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DestinationRetryableRefusal {
    DestinationUnavailable,
    DestinationQuotaExceeded,
    DeadlineExpiredBeforeAdmission,
}

/// Deterministic terminal destination refusal leaving zero destination effect
/// and zero destination charge; source retains custody rather than silently
/// losing the message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DestinationTerminalRefusal {
    StaleDestinationAuthority,
    MessageTooLargeForDestination,
    UnsupportedDestinationProfile,
}

/// Complete classification of what the delivery boundary observed from a
/// forwarding delivery attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DestinationDeliveryOutcome {
    /// Verified durable destination commit (first commit or idempotent
    /// duplicate). The only outcome class that can complete a source outbox
    /// obligation.
    Acknowledged(Box<DestinationAcknowledgement>),
    /// No destination acknowledgement was received (crash or dropped reply).
    MissingAcknowledgement,
    /// Post-submission outcome is ambiguous (for example `PrimaryError::Unknown`
    /// or crash between destination commit and reply). Must retry with the same
    /// [`ForwardingOperationId`].
    Ambiguous,
    /// Retryable destination refusal (zero effect, zero destination charge).
    RetryableRefusal(DestinationRetryableRefusal),
    /// Terminal destination refusal (zero effect, zero destination charge;
    /// source retains custody to prevent message loss).
    TerminalRefusal(DestinationTerminalRefusal),
}

impl DestinationDeliveryOutcome {
    pub fn acknowledged(ack: DestinationAcknowledgement) -> Self {
        Self::Acknowledged(Box::new(ack))
    }
}

/// Domain-verified proof that a [`DestinationAcknowledgement`] matches a
/// [`ForwardingPlan`]'s exact source/destination placement, entity incarnations,
/// effect kind, and quota semantics for one pending obligation.
///
/// Constructed only via [`ForwardingPlan::verify_destination_acknowledgement`]
/// or [`ForwardingPlan::evaluate_source_completion`]. Authenticating that the
/// destination consensus group actually committed `destination_term` /
/// `destination_commit_index` belongs to the live delivery boundary (#515).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedSourceCompletion {
    operation_id: ForwardingOperationId,
    source_owner: ForwardingQuotaOwner,
    destination_owner: ForwardingQuotaOwner,
    destination_term: u64,
    destination_commit_index: u64,
    effect: DestinationCommitEffect,
    status: DestinationDeliveryStatus,
}

impl VerifiedSourceCompletion {
    pub(super) fn new(
        operation_id: ForwardingOperationId,
        source_owner: ForwardingQuotaOwner,
        destination_owner: ForwardingQuotaOwner,
        commit: DestinationCommitProof,
        status: DestinationDeliveryStatus,
    ) -> Self {
        Self {
            operation_id,
            source_owner,
            destination_owner,
            destination_term: commit.term,
            destination_commit_index: commit.commit_index,
            effect: commit.effect,
            status,
        }
    }

    pub fn operation_id(&self) -> &ForwardingOperationId {
        &self.operation_id
    }

    pub fn source_owner(&self) -> &ForwardingQuotaOwner {
        &self.source_owner
    }

    pub fn destination_owner(&self) -> &ForwardingQuotaOwner {
        &self.destination_owner
    }

    pub const fn destination_term(&self) -> u64 {
        self.destination_term
    }

    pub const fn destination_commit_index(&self) -> u64 {
        self.destination_commit_index
    }

    pub const fn effect(&self) -> DestinationCommitEffect {
        self.effect
    }

    pub const fn status(&self) -> DestinationDeliveryStatus {
        self.status
    }
}

/// Authoritative source-side decision for a pending forwarding obligation given
/// an observed [`DestinationDeliveryOutcome`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceCompletionDecision {
    /// Destination durably committed under the exact expected destination
    /// placement and incarnation; source may commit completion and release its
    /// source outbox quota.
    Complete(Box<VerifiedSourceCompletion>),
    /// Destination delivery is not yet acknowledged; source MUST retain the
    /// outbox obligation and its source quota charge across retries/restarts.
    RetainPendingForRetry,
    /// Destination deterministically refused without committing; source MUST
    /// NOT treat this as delivered or silently discard the obligation. The
    /// source owner retains custody and reclaims its outbox quota only after
    /// committing an explicit source-side dead-letter or operator disposition
    /// (#514 / #515).
    RetainForTerminalDisposition(DestinationTerminalRefusal),
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct DestinationOperationKey {
    source_fingerprint: [u8; 32],
    source_owner: EntityPath,
    source_generation: u64,
    obligation_sequence: SequenceNumber,
}

impl DestinationOperationKey {
    fn from_operation(operation_id: &ForwardingOperationId) -> Self {
        let auth = operation_id.source_authority();
        Self {
            source_fingerprint: *auth.placement().fingerprint(),
            source_owner: auth.owner().clone(),
            source_generation: auth.generation(),
            obligation_sequence: operation_id.obligation_sequence(),
        }
    }
}

/// Pure per-owner quota ledger enforcing strict source/destination separation,
/// per-obligation charge tracking, checked arithmetic, verified-acknowledgement
/// source release, explicit terminal-disposition reclamation, and idempotent
/// zero-charge duplicate delivery (#513 / #514 / #515).
///
/// Performs no storage I/O and defines no persisted format; it specifies the
/// exact deterministic accounting transitions that #514 and #515 must preserve.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingQuotaAccount {
    owner: ForwardingQuotaOwner,
    committed_bytes: u64,
    limit_bytes: Option<u64>,
    pending_source_obligations: BTreeMap<SequenceNumber, u64>,
    committed_destination_operations: BTreeSet<DestinationOperationKey>,
}

impl ForwardingQuotaAccount {
    pub fn new(
        owner: ForwardingQuotaOwner,
        limit_bytes: Option<u64>,
    ) -> Result<Self, ForwardingQuotaError> {
        if limit_bytes == Some(0) {
            return Err(ForwardingQuotaError::InvalidZeroLimit);
        }
        Ok(Self {
            owner,
            committed_bytes: 0,
            limit_bytes,
            pending_source_obligations: BTreeMap::new(),
            committed_destination_operations: BTreeSet::new(),
        })
    }

    pub fn owner(&self) -> &ForwardingQuotaOwner {
        &self.owner
    }

    pub const fn committed_bytes(&self) -> u64 {
        self.committed_bytes
    }

    pub fn active_obligations(&self) -> u64 {
        match self.owner.side() {
            ForwardingSide::Source => self.pending_source_obligations.len() as u64,
            ForwardingSide::Destination => self.committed_destination_operations.len() as u64,
        }
    }

    pub fn pending_source_charge(&self, sequence: SequenceNumber) -> Option<u64> {
        self.pending_source_obligations.get(&sequence).copied()
    }

    pub fn has_committed_destination_operation(
        &self,
        operation_id: &ForwardingOperationId,
    ) -> bool {
        self.committed_destination_operations
            .contains(&DestinationOperationKey::from_operation(operation_id))
    }

    pub const fn limit_bytes(&self) -> Option<u64> {
        self.limit_bytes
    }

    /// Evaluates and charges one source outbox obligation against the source
    /// owner's quota at source commit, binding the exact byte charge to
    /// `operation_id`.
    ///
    /// Refuses destination accounts, wrong placements/generations, duplicate
    /// pending obligation sequences, oversized messages for the source entity,
    /// zero charges, overflow, and over-limit commitments without mutating the
    /// original account.
    pub fn admit_source_outbox(
        &self,
        plan: &ForwardingPlan,
        operation_id: &ForwardingOperationId,
        message_bytes: usize,
        outbox_charge_bytes: u64,
    ) -> Result<Self, ForwardingQuotaError> {
        self.owner.require_match(plan.quota().source().owner())?;
        if operation_id.source_authority() != self.owner.authority() {
            return Err(ForwardingQuotaError::OwnerMismatch {
                side: ForwardingSide::Source,
            });
        }
        let sequence = operation_id.obligation_sequence();
        if self.pending_source_obligations.contains_key(&sequence) {
            return Err(ForwardingQuotaError::DuplicateSourceObligation { sequence });
        }
        let next_bytes = Self::source_admission_total(
            plan.quota().source(),
            self.committed_bytes,
            self.limit_bytes,
            message_bytes,
            outbox_charge_bytes,
        )?;
        let mut next_pending = self.pending_source_obligations.clone();
        next_pending.insert(sequence, outbox_charge_bytes);
        Ok(Self {
            owner: self.owner.clone(),
            committed_bytes: next_bytes,
            limit_bytes: self.limit_bytes,
            pending_source_obligations: next_pending,
            committed_destination_operations: self.committed_destination_operations.clone(),
        })
    }

    // The indexed outbox already selects the exact owner ledger and checks
    // the new key against its high-water mark. It needs the same quota rule
    // without loading every other pending obligation.
    pub(super) fn source_admission_total(
        source: &SourceQuotaOwnership,
        committed_bytes: u64,
        limit_bytes: Option<u64>,
        message_bytes: usize,
        outbox_charge_bytes: u64,
    ) -> Result<u64, ForwardingQuotaError> {
        let max_message_bytes = source.max_message_bytes();
        if message_bytes > max_message_bytes {
            return Err(ForwardingQuotaError::MessageTooLarge {
                side: ForwardingSide::Source,
                message_bytes,
                max_message_bytes,
            });
        }
        if outbox_charge_bytes == 0 {
            return Err(ForwardingQuotaError::ZeroCharge);
        }
        let next_bytes = committed_bytes
            .checked_add(outbox_charge_bytes)
            .ok_or(ForwardingQuotaError::ArithmeticOverflow)?;
        if let Some(limit) = limit_bytes
            && next_bytes > limit
        {
            return Err(ForwardingQuotaError::QuotaExceeded {
                side: ForwardingSide::Source,
                committed: committed_bytes,
                additional: outbox_charge_bytes,
                limit,
            });
        }
        Ok(next_bytes)
    }

    /// Releases the exact recorded byte charge of the single pending source
    /// outbox obligation named by `completion.operation_id()`.
    ///
    /// A duplicate or already-applied completion for an obligation that was
    /// already released fails cleanly with
    /// [`ForwardingQuotaError::ObligationNotPending`] without touching any
    /// other open obligation on the same source owner.
    pub fn release_source_outbox(
        &self,
        completion: &VerifiedSourceCompletion,
    ) -> Result<Self, ForwardingQuotaError> {
        self.owner.require_match(completion.source_owner())?;
        if completion.operation_id().source_authority() != self.owner.authority() {
            return Err(ForwardingQuotaError::OwnerMismatch {
                side: ForwardingSide::Source,
            });
        }
        self.remove_pending_source_obligation(completion.operation_id().obligation_sequence())
    }

    /// Reclaims the exact recorded byte charge of a pending source outbox
    /// obligation after the source owner explicitly commits a terminal
    /// source-side disposition (such as dead-lettering) in response to
    /// [`SourceCompletionDecision::RetainForTerminalDisposition`].
    ///
    /// Refuses [`SourceCompletionDecision::RetainPendingForRetry`] and
    /// [`SourceCompletionDecision::Complete`] (which must use
    /// [`Self::release_source_outbox`]), and refuses already-reclaimed
    /// obligations.
    pub fn reclaim_source_outbox_for_terminal_disposition(
        &self,
        operation_id: &ForwardingOperationId,
        decision: &SourceCompletionDecision,
    ) -> Result<Self, ForwardingQuotaError> {
        if self.owner.side() != ForwardingSide::Source {
            return Err(ForwardingQuotaError::WrongSide {
                expected: ForwardingSide::Source,
                found: self.owner.side(),
            });
        }
        if operation_id.source_authority() != self.owner.authority() {
            return Err(ForwardingQuotaError::OwnerMismatch {
                side: ForwardingSide::Source,
            });
        }
        if !matches!(
            decision,
            SourceCompletionDecision::RetainForTerminalDisposition(_)
        ) {
            return Err(ForwardingQuotaError::InvalidTerminalReclamation);
        }
        self.remove_pending_source_obligation(operation_id.obligation_sequence())
    }

    fn remove_pending_source_obligation(
        &self,
        sequence: SequenceNumber,
    ) -> Result<Self, ForwardingQuotaError> {
        let mut next_pending = self.pending_source_obligations.clone();
        let Some(recorded_bytes) = next_pending.remove(&sequence) else {
            return Err(ForwardingQuotaError::ObligationNotPending { sequence });
        };
        let next_bytes = self
            .committed_bytes
            .checked_sub(recorded_bytes)
            .ok_or(ForwardingQuotaError::ArithmeticUnderflow)?;
        Ok(Self {
            owner: self.owner.clone(),
            committed_bytes: next_bytes,
            limit_bytes: self.limit_bytes,
            pending_source_obligations: next_pending,
            committed_destination_operations: self.committed_destination_operations.clone(),
        })
    }

    /// Evaluates and charges one forwarded delivery identified by `operation_id`
    /// against the destination owner's quota.
    ///
    /// If `operation_id` was already committed on this destination account, the
    /// duplicate/retried presentation creates no second effect and incurs zero
    /// additional charge, succeeding even when the destination account is at
    /// its byte limit.
    pub fn admit_destination_delivery(
        &self,
        plan: &ForwardingPlan,
        operation_id: &ForwardingOperationId,
        message_bytes: usize,
        destination_charge_bytes: u64,
    ) -> Result<(Self, DestinationDeliveryStatus, DestinationQuotaCharge), ForwardingQuotaError>
    {
        self.owner
            .require_match(plan.quota().destination().owner())?;
        if operation_id.source_authority() != plan.source().authority() {
            return Err(ForwardingQuotaError::OwnerMismatch {
                side: ForwardingSide::Source,
            });
        }
        let op_key = DestinationOperationKey::from_operation(operation_id);
        if self.committed_destination_operations.contains(&op_key) {
            return Ok((
                self.clone(),
                DestinationDeliveryStatus::DuplicateAlreadyCommitted,
                DestinationQuotaCharge::ZeroDuplicate,
            ));
        }
        let max_message_bytes = plan.quota().destination().max_message_bytes();
        if message_bytes > max_message_bytes {
            return Err(ForwardingQuotaError::MessageTooLarge {
                side: ForwardingSide::Destination,
                message_bytes,
                max_message_bytes,
            });
        }
        if destination_charge_bytes == 0 {
            return Err(ForwardingQuotaError::ZeroCharge);
        }
        let next_bytes = self
            .committed_bytes
            .checked_add(destination_charge_bytes)
            .ok_or(ForwardingQuotaError::ArithmeticOverflow)?;
        if let Some(limit) = self.limit_bytes
            && next_bytes > limit
        {
            return Err(ForwardingQuotaError::QuotaExceeded {
                side: ForwardingSide::Destination,
                committed: self.committed_bytes,
                additional: destination_charge_bytes,
                limit,
            });
        }
        let mut next_committed = self.committed_destination_operations.clone();
        next_committed.insert(op_key);
        Ok((
            Self {
                owner: self.owner.clone(),
                committed_bytes: next_bytes,
                limit_bytes: self.limit_bytes,
                pending_source_obligations: self.pending_source_obligations.clone(),
                committed_destination_operations: next_committed,
            },
            DestinationDeliveryStatus::FirstCommit,
            DestinationQuotaCharge::ChargedOnce {
                bytes: destination_charge_bytes,
            },
        ))
    }
}

/// Errors produced when constructing or verifying a destination acknowledgement
/// for source outbox completion (#513 / #514 / #515).
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum ForwardingCompletionError {
    #[error("forwarding operation identity requires a live non-shadow source and nonzero sequence")]
    InvalidOperationId,
    #[error("destination acknowledgement requires a live non-shadow queue or topic authority")]
    InvalidDestinationAuthority,
    #[error("destination acknowledgement source placement does not match the pending obligation")]
    SourcePlacementMismatch,
    #[error("destination acknowledgement source authority does not match the pending obligation")]
    SourceAuthorityMismatch,
    #[error("destination acknowledgement operation sequence does not match the pending obligation")]
    OperationIdMismatch,
    #[error("destination acknowledgement placement does not match the planned destination group")]
    DestinationPlacementMismatch,
    #[error(
        "destination acknowledgement authority does not match the planned destination incarnation"
    )]
    DestinationAuthorityMismatch,
    #[error("destination acknowledgement is missing nonzero commit term, index, or sequence")]
    MissingCommitEvidence,
    #[error("destination acknowledgement effect kind does not match the destination role")]
    DestinationEffectKindMismatch,
    #[error("first destination commit acknowledgement must report a nonzero single quota charge")]
    InvalidFirstCommitQuotaCharge,
    #[error("duplicate destination acknowledgement must report zero second quota charge")]
    InconsistentDuplicateQuotaCharge,
}

/// Errors produced when evaluating source or destination quota accounting.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum ForwardingQuotaError {
    #[error("quota limit must be nonzero when bounded")]
    InvalidZeroLimit,
    #[error("quota operation targets {found:?} account, expected {expected:?}")]
    WrongSide {
        expected: ForwardingSide,
        found: ForwardingSide,
    },
    #[error("quota account owner does not match the planned {side:?} placement and incarnation")]
    OwnerMismatch { side: ForwardingSide },
    #[error("message of {message_bytes} bytes exceeds {side:?} limit of {max_message_bytes} bytes")]
    MessageTooLarge {
        side: ForwardingSide,
        message_bytes: usize,
        max_message_bytes: usize,
    },
    #[error("quota charge or release bytes must be nonzero")]
    ZeroCharge,
    #[error("{side:?} quota exceeded: committed {committed} + {additional} exceeds limit {limit}")]
    QuotaExceeded {
        side: ForwardingSide,
        committed: u64,
        additional: u64,
        limit: u64,
    },
    #[error("source outbox obligation {sequence} is already pending")]
    DuplicateSourceObligation { sequence: SequenceNumber },
    #[error("source outbox obligation {sequence} is not pending on this owner")]
    ObligationNotPending { sequence: SequenceNumber },
    #[error(
        "source terminal quota reclamation requires an explicit RetainForTerminalDisposition decision"
    )]
    InvalidTerminalReclamation,
    #[error("quota accounting overflowed")]
    ArithmeticOverflow,
    #[error("quota accounting underflowed")]
    ArithmeticUnderflow,
}

pub(super) fn verify_expected_operation(
    expected_source: &PlacementBoundAuthority,
    operation: &ForwardingOperationId,
) -> Result<(), ForwardingCompletionError> {
    if operation.source_authority().placement() != expected_source.placement() {
        return Err(ForwardingCompletionError::SourcePlacementMismatch);
    }
    if operation.source_authority() != expected_source {
        return Err(ForwardingCompletionError::SourceAuthorityMismatch);
    }
    Ok(())
}

pub(super) fn verify_effect_matches_destination(
    role: ForwardingDestinationRole,
    effect: DestinationCommitEffect,
) -> Result<(), ForwardingCompletionError> {
    if effect.sequence().as_u64() == 0 {
        return Err(ForwardingCompletionError::MissingCommitEvidence);
    }
    match (role, effect) {
        (ForwardingDestinationRole::Queue, DestinationCommitEffect::QueueEnqueued { .. })
        | (ForwardingDestinationRole::Topic, DestinationCommitEffect::TopicPublished { .. }) => {
            Ok(())
        }
        _ => Err(ForwardingCompletionError::DestinationEffectKindMismatch),
    }
}

pub(super) fn verify_status_and_quota_charge(
    status: DestinationDeliveryStatus,
    quota_charge: DestinationQuotaCharge,
) -> Result<(), ForwardingCompletionError> {
    match (status, quota_charge) {
        (DestinationDeliveryStatus::FirstCommit, DestinationQuotaCharge::ChargedOnce { bytes })
            if bytes > 0 =>
        {
            Ok(())
        }
        (DestinationDeliveryStatus::FirstCommit, _) => {
            Err(ForwardingCompletionError::InvalidFirstCommitQuotaCharge)
        }
        (
            DestinationDeliveryStatus::DuplicateAlreadyCommitted,
            DestinationQuotaCharge::ZeroDuplicate,
        ) => Ok(()),
        (DestinationDeliveryStatus::DuplicateAlreadyCommitted, _) => {
            Err(ForwardingCompletionError::InconsistentDuplicateQuotaCharge)
        }
    }
}
