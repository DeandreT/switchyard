//! Immutable placement-group transaction planning and execution (V17).
//!
//! Plans a bounded set of immediate original AMQP sends (to ordinary non-finite
//! non-session queues and topics) and peek-lock completions (on ordinary queues
//! and subscriptions) within one immutable [`TransactionPlacement`].
//!
//! Validation of all explicit incarnations/profiles and complete same-group
//! topic graphs precedes `Clock` reads and all staged writes. Every physical
//! read/scan, topic member, rule row, rule byte, filter/action work unit,
//! candidate fanout copy, pre-coalescing mutation, mutation byte, and encoded
//! terminal reply + wake hint is charged deterministically against frozen V17
//! ceilings. Any deterministic refusal discards the entire read-through overlay
//! without modifying domain rows or `Clock`; verified metadata corruption and
//! storage faults propagate separately as infrastructure faults.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use storage::{StateStore, WriteBatch};
use thiserror::Error;

use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DestinationCommitEffect,
    DurableProposalError, EntityBinding, EntityBindingKind, EntityPath, LockToken,
    MAX_SUBSCRIPTION_RULES, MAX_TOPIC_SQL_RULES, MAX_TOPIC_SUBSCRIPTIONS, MessageContent,
    QueueCapacity, RuleFilter, SequenceNumber, SubscriptionName, Timestamp, TopicConfig,
    TransactionOperationOutcome, TransactionProposal, capacity_fence, codec, keys,
};

use super::{
    budget::{
        GroupTransactionLimits, MAX_GROUP_TRANSACTION_AMQP_BYTES, MAX_GROUP_TRANSACTION_OPERATIONS,
        MAX_GROUP_TRANSACTION_TARGETS, TransactionBudgetKind,
    },
    placement::{
        PlacementBoundAuthority, TransactionPlacement, TransactionPlacementError,
        TransactionTargetRole, map_capacity_fence,
    },
    require_immediate_amqp,
    staged::BudgetedStaged,
};
use crate::machine::{
    StateMachine,
    incarnations::Kind,
    send::{SendInput, effective_time_to_live, message_record},
    topic::{
        SubscriptionFanoutState, filter_properties, plan_copies_budgeted, populated_entities,
        reserve_sequence, stage_copies, validate_topic_input,
    },
    topic_routing::{CompiledRules, ProgramCache},
};

/// One explicit client operation submitted for a placement-group transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlacementTransactionOperation {
    /// Unsettled single format-zero original AMQP send to an ordinary queue or
    /// ordinary topic using Azure-text ID filter projection.
    SendAmqp {
        authority: PlacementBoundAuthority,
        bytes: Vec<u8>,
    },
    /// Transactional completion of an already peek-locked ordinary queue or
    /// subscription delivery carrying its retained binding, sequence, and token.
    Complete {
        authority: PlacementBoundAuthority,
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
}

impl PlacementTransactionOperation {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        match self {
            Self::SendAmqp { authority, .. } | Self::Complete { authority, .. } => authority,
        }
    }

    pub fn amqp_bytes(&self) -> usize {
        match self {
            Self::SendAmqp { bytes, .. } => bytes.len(),
            Self::Complete { .. } => 0,
        }
    }
}

/// Canonical target-indexed operation stored inside [`PlacementGroupTransaction`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IndexedTransactionOperation {
    SendAmqp {
        target: usize,
        bytes: Vec<u8>,
    },
    Complete {
        target: usize,
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
}

impl IndexedTransactionOperation {
    pub const fn target_index(&self) -> usize {
        match self {
            Self::SendAmqp { target, .. } | Self::Complete { target, .. } => *target,
        }
    }

    pub fn amqp_bytes(&self) -> usize {
        match self {
            Self::SendAmqp { bytes, .. } => bytes.len(),
            Self::Complete { .. } => 0,
        }
    }
}

/// Pure construction/shape errors before store I/O or primary submission.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum GroupTransactionBuildError {
    #[error(
        "placement-group transaction must contain between 1 and {MAX_GROUP_TRANSACTION_OPERATIONS} operations"
    )]
    OperationCount,
    #[error(
        "placement-group transaction exceeds {MAX_GROUP_TRANSACTION_TARGETS} distinct explicit targets"
    )]
    TargetCount,
    #[error(
        "placement-group transaction AMQP send data exceeds {MAX_GROUP_TRANSACTION_AMQP_BYTES} bytes"
    )]
    AmqpBytes,
    #[error("placement-group transaction exceeds the 512 KiB V17 proposal encoding limit")]
    EncodedTooLarge,
    #[error("placement-group transaction contains conflicting authorities for the same target")]
    ConflictingTargetAuthority,
    #[error("operation {index} target kind is ineligible for its transaction role")]
    IneligibleTargetRole { index: usize },
    #[error("operation {index} placement authority is invalid: {source}")]
    Placement {
        index: usize,
        #[source]
        source: TransactionPlacementError,
    },
}

/// Validated, bounded, same-placement multi-entity transaction plan ready for
/// V17 encoding, forwarding, and atomic indexed apply.
///
/// Distinct explicit targets are retained in canonical first-appearance order.
/// Encoded V17 size is checked against the worst-case stamped timestamp so a
/// transaction accepted at staging cannot overflow the 512 KiB proposal ceiling
/// when the primary stamps `issued_at`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementGroupTransaction {
    placement: TransactionPlacement,
    targets: Vec<EntityBinding>,
    operations: Vec<IndexedTransactionOperation>,
    amqp_bytes: usize,
}

impl PlacementGroupTransaction {
    pub fn new(
        placement: TransactionPlacement,
        operations: Vec<PlacementTransactionOperation>,
    ) -> Result<Self, GroupTransactionBuildError> {
        if operations.is_empty() || operations.len() > MAX_GROUP_TRANSACTION_OPERATIONS {
            return Err(GroupTransactionBuildError::OperationCount);
        }
        let mut targets: Vec<EntityBinding> = Vec::new();
        let mut target_index_by_path: BTreeMap<EntityPath, usize> = BTreeMap::new();
        let mut indexed = Vec::with_capacity(operations.len());
        let mut amqp_bytes = 0usize;

        for (index, operation) in operations.into_iter().enumerate() {
            let (authority, role, payload) = match operation {
                PlacementTransactionOperation::SendAmqp { authority, bytes } => {
                    let role = match authority.kind() {
                        EntityBindingKind::Queue => TransactionTargetRole::QueueSend,
                        EntityBindingKind::Topic => TransactionTargetRole::TopicPublish,
                        EntityBindingKind::Subscription => {
                            return Err(GroupTransactionBuildError::IneligibleTargetRole { index });
                        }
                    };
                    (authority, role, OperationPayload::SendAmqp(bytes))
                }
                PlacementTransactionOperation::Complete {
                    authority,
                    sequence,
                    lock_token,
                } => {
                    let role = match authority.kind() {
                        EntityBindingKind::Queue => TransactionTargetRole::QueueSettle,
                        EntityBindingKind::Subscription => {
                            TransactionTargetRole::SubscriptionSettle
                        }
                        EntityBindingKind::Topic => {
                            return Err(GroupTransactionBuildError::IneligibleTargetRole { index });
                        }
                    };
                    (
                        authority,
                        role,
                        OperationPayload::Complete {
                            sequence,
                            lock_token,
                        },
                    )
                }
            };
            authority
                .require_placement(&placement)
                .map_err(|source| GroupTransactionBuildError::Placement { index, source })?;
            if authority.is_shadow() {
                return Err(GroupTransactionBuildError::Placement {
                    index,
                    source: TransactionPlacementError::ShadowAlias,
                });
            }
            if authority.generation() == 0 {
                return Err(GroupTransactionBuildError::Placement {
                    index,
                    source: TransactionPlacementError::StaleAuthority,
                });
            }
            role.validate_target_path(authority.target())
                .map_err(|source| GroupTransactionBuildError::Placement { index, source })?;

            let binding = authority.into_binding();
            let target_idx = match target_index_by_path.get(binding.target()) {
                Some(&existing) => {
                    if targets[existing] != binding {
                        return Err(GroupTransactionBuildError::ConflictingTargetAuthority);
                    }
                    existing
                }
                None => {
                    if targets.len() == MAX_GROUP_TRANSACTION_TARGETS {
                        return Err(GroupTransactionBuildError::TargetCount);
                    }
                    let next = targets.len();
                    target_index_by_path.insert(binding.target().clone(), next);
                    targets.push(binding);
                    next
                }
            };

            match payload {
                OperationPayload::SendAmqp(bytes) => {
                    amqp_bytes = amqp_bytes
                        .checked_add(bytes.len())
                        .filter(|total| *total <= MAX_GROUP_TRANSACTION_AMQP_BYTES)
                        .ok_or(GroupTransactionBuildError::AmqpBytes)?;
                    indexed.push(IndexedTransactionOperation::SendAmqp {
                        target: target_idx,
                        bytes,
                    });
                }
                OperationPayload::Complete {
                    sequence,
                    lock_token,
                } => {
                    indexed.push(IndexedTransactionOperation::Complete {
                        target: target_idx,
                        sequence,
                        lock_token,
                    });
                }
            }
        }

        let transaction = Self {
            placement,
            targets,
            operations: indexed,
            amqp_bytes,
        };
        // Reserve worst-case 10-byte postcard timestamp varint so primary
        // stamping can never push an admitted transaction past 512 KiB.
        TransactionProposal::from_checked_parts(
            transaction.clone(),
            Timestamp::from_millis(u64::MAX),
        )
        .encode()
        .map_err(|error| match error {
            DurableProposalError::TooLarge => GroupTransactionBuildError::EncodedTooLarge,
            _ => GroupTransactionBuildError::ConflictingTargetAuthority,
        })?;
        Ok(transaction)
    }

    pub(crate) fn from_canonical_parts(
        placement: TransactionPlacement,
        targets: Vec<EntityBinding>,
        operations: Vec<IndexedTransactionOperation>,
        amqp_bytes: usize,
    ) -> Self {
        Self {
            placement,
            targets,
            operations,
            amqp_bytes,
        }
    }

    pub fn placement(&self) -> &TransactionPlacement {
        &self.placement
    }

    pub fn targets(&self) -> &[EntityBinding] {
        &self.targets
    }

    pub fn operations(&self) -> &[IndexedTransactionOperation] {
        &self.operations
    }

    pub fn amqp_bytes(&self) -> usize {
        self.amqp_bytes
    }

    /// Returns the explicit target path and required `(needs_send, needs_listen)`
    /// permissions for every distinct target in canonical order.
    pub fn explicit_permissions(&self) -> Vec<(EntityPath, bool, bool)> {
        let mut flags = vec![(false, false); self.targets.len()];
        for op in &self.operations {
            match op {
                IndexedTransactionOperation::SendAmqp { target, .. } => flags[*target].0 = true,
                IndexedTransactionOperation::Complete { target, .. } => flags[*target].1 = true,
            }
        }
        self.targets
            .iter()
            .zip(flags)
            .map(|(binding, (send, listen))| (binding.target().clone(), send, listen))
            .collect()
    }
}

enum OperationPayload {
    SendAmqp(Vec<u8>),
    Complete {
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
}

/// Errors produced by direct local [`StateMachine::apply_group_transaction`].
#[derive(Debug, Error, Eq, PartialEq)]
pub enum GroupTransactionError {
    #[error("placement-group transaction deterministically refused: {0}")]
    Refused(BrokerError),
    #[error("placement-group transaction infrastructure fault: {0}")]
    Fault(BrokerError),
    #[error("placement-group transaction commit failed; the batch may have persisted: {0}")]
    Commit(#[source] storage::StorageError),
}

impl GroupTransactionError {
    pub const fn is_infrastructure_fault(&self) -> bool {
        matches!(self, Self::Fault(_) | Self::Commit(_))
    }
}

#[derive(Debug)]
pub(crate) enum GroupTransactionFailure {
    Deterministic(BrokerError),
    Fault(BrokerError),
}

struct PreparedTopicState {
    config: TopicConfig,
    subscriptions: Vec<EntityPath>,
    fanout: Vec<SubscriptionFanoutState>,
}

enum ResolvedTargetPlan {
    Queue,
    Subscription,
    Topic(PreparedTopicState),
}

#[derive(Serialize)]
struct WireOutcome<'a> {
    outcomes: &'a [WireOpOutcome],
    deliverable_entities: &'a [&'a str],
}

#[derive(Serialize)]
enum WireOpOutcome {
    Sent(u64),
    DuplicateSuppressed(u64),
    Published(u64),
    Completed,
}

impl From<TransactionOperationOutcome> for WireOpOutcome {
    fn from(value: TransactionOperationOutcome) -> Self {
        match value {
            TransactionOperationOutcome::Sent { sequence } => Self::Sent(sequence.as_u64()),
            TransactionOperationOutcome::DuplicateSuppressed { sequence } => {
                Self::DuplicateSuppressed(sequence.as_u64())
            }
            TransactionOperationOutcome::Published { sequence } => {
                Self::Published(sequence.as_u64())
            }
            TransactionOperationOutcome::Completed => Self::Completed,
        }
    }
}

fn classify_broker_error<S: StateStore>(
    staged: &BudgetedStaged<S>,
    error: BrokerError,
) -> GroupTransactionFailure {
    if let Some(limit) = staged.budget_exceeded() {
        return GroupTransactionFailure::Deterministic(BrokerError::TransactionBudgetExceeded {
            limit,
        });
    }
    if is_deterministic_transaction_refusal(&error) {
        GroupTransactionFailure::Deterministic(error)
    } else {
        GroupTransactionFailure::Fault(error)
    }
}

fn classify_placement_error<S: StateStore>(
    staged: &BudgetedStaged<S>,
    error: TransactionPlacementError,
) -> GroupTransactionFailure {
    if let Some(limit) = staged.budget_exceeded() {
        return GroupTransactionFailure::Deterministic(BrokerError::TransactionBudgetExceeded {
            limit,
        });
    }
    if error.is_infrastructure_fault() {
        GroupTransactionFailure::Fault(error.into_broker_error())
    } else {
        GroupTransactionFailure::Deterministic(error.into_broker_error())
    }
}

pub(crate) fn is_deterministic_transaction_refusal(error: &BrokerError) -> bool {
    use BrokerError as E;
    matches!(
        error,
        E::StaleEntityBinding
            | E::InvalidEntityBinding
            | E::ClockRegression { .. }
            | E::QueueNotFound
            | E::TopicNotFound
            | E::SubscriptionNotFound
            | E::EntityNotFound
            | E::SubscriptionSendNotAllowed
            | E::TopicSessionNotSupported
            | E::DeadLetterQueueIsReserved
            | E::SessionRequired
            | E::SessionNotSupported
            | E::MessageNotFound { .. }
            | E::MessageNotLocked { .. }
            | E::LockTokenMismatch { .. }
            | E::LockExpired { .. }
            | E::MessageTooLarge { .. }
            | E::MessageIdTooLong { .. }
            | E::SequenceNumberExhausted
            | E::MessageContent(_)
            | E::RuleConfig(_)
            | E::TransactionUnsupportedProfile
            | E::TransactionUnsupportedAmqp { .. }
            | E::TransactionBudgetExceeded { .. }
    )
}

impl<S: StateStore> StateMachine<S> {
    /// Plans a placement-group transaction under the frozen V17 ceilings and
    /// commits its single atomic batch locally.
    ///
    /// Callers must hold exclusive write ownership over the store (including
    /// `Clock` and any aliases). Never retry [`GroupTransactionError::Commit`].
    pub fn apply_group_transaction(
        &mut self,
        transaction: &PlacementGroupTransaction,
        issued_at: Timestamp,
        expected_placement: Option<&TransactionPlacement>,
    ) -> Result<CommandOutcome, GroupTransactionError> {
        self.apply_group_transaction_with_limits(
            transaction,
            issued_at,
            expected_placement,
            GroupTransactionLimits::DEFAULT,
        )
    }

    /// Planning control variant allowing tightened (never raised) ceilings for
    /// Memory/Fjall budget-exhaustion qualification.
    pub fn apply_group_transaction_with_limits(
        &mut self,
        transaction: &PlacementGroupTransaction,
        issued_at: Timestamp,
        expected_placement: Option<&TransactionPlacement>,
        limits: GroupTransactionLimits,
    ) -> Result<CommandOutcome, GroupTransactionError> {
        let (outcome, batch) = self
            .prepare_group_transaction_with_limits(
                transaction,
                issued_at,
                expected_placement,
                limits,
            )
            .map_err(|failure| match failure {
                GroupTransactionFailure::Deterministic(error) => {
                    GroupTransactionError::Refused(error)
                }
                GroupTransactionFailure::Fault(error) => GroupTransactionError::Fault(error),
            })?;
        if !batch.is_empty() {
            self.store()
                .apply(batch)
                .map_err(GroupTransactionError::Commit)?;
        }
        Ok(outcome)
    }

    pub(crate) fn prepare_group_transaction_with_limits(
        &self,
        transaction: &PlacementGroupTransaction,
        issued_at: Timestamp,
        expected_placement: Option<&TransactionPlacement>,
        limits: GroupTransactionLimits,
    ) -> Result<(CommandOutcome, WriteBatch), GroupTransactionFailure> {
        if let Some(expected) = expected_placement
            && let Err(error) = expected.check_same(transaction.placement())
        {
            return Err(GroupTransactionFailure::Deterministic(
                error.into_broker_error(),
            ));
        }

        let staged = BudgetedStaged::new(self.store().clone(), limits);
        let machine = StateMachine::new(staged.clone());
        let placement = transaction.placement();

        // Phase 1: Validate every explicit incarnation/profile and load the
        // complete same-group topic membership/rule graphs before reading Clock
        // or staging any mutation.
        let mut resolved_targets = Vec::with_capacity(transaction.targets().len());
        let mut program_cache = ProgramCache::default();
        for binding in transaction.targets() {
            let authority = placement
                .bind_authority(binding.clone())
                .map_err(|error| classify_placement_error(&staged, error))?;
            let plan = match authority.kind() {
                EntityBindingKind::Queue => {
                    machine
                        .resolve_transaction_queue(placement, &authority)
                        .map_err(|error| classify_placement_error(&staged, error))?;
                    ResolvedTargetPlan::Queue
                }
                EntityBindingKind::Subscription => {
                    machine
                        .resolve_transaction_subscription(placement, &authority)
                        .map_err(|error| classify_placement_error(&staged, error))?;
                    ResolvedTargetPlan::Subscription
                }
                EntityBindingKind::Topic => {
                    let topic = machine.resolve_budgeted_topic_plan(
                        placement,
                        &authority,
                        &staged,
                        &mut program_cache,
                    )?;
                    ResolvedTargetPlan::Topic(topic)
                }
            };
            resolved_targets.push(plan);
        }

        // Phase 2: Check monotonic Clock once, then plan every operation in
        // submitted order against the read-through overlay with one timestamp.
        machine
            .check_issued_at(issued_at)
            .map_err(|error| classify_broker_error(&staged, error))?;

        let mut outcomes = Vec::with_capacity(transaction.operations().len());
        let mut deliverable_set = BTreeSet::new();
        let mut deliverable_entities = Vec::new();

        for (index, operation) in transaction.operations().iter().enumerate() {
            let target_idx = operation.target_index();
            let binding = &transaction.targets()[target_idx];
            let namespace = binding.namespace();
            let entity = binding.target();
            let mut op_batch = WriteBatch::default();

            match operation {
                IndexedTransactionOperation::SendAmqp { bytes, .. } => {
                    require_immediate_amqp(bytes, index).map_err(|error| {
                        let broker = match error {
                            super::TransactionError::UnsupportedAmqp { index } => {
                                BrokerError::TransactionUnsupportedAmqp { index }
                            }
                            super::TransactionError::Operation { source, .. } => source,
                            _ => BrokerError::TransactionUnsupportedAmqp { index },
                        };
                        classify_broker_error(&staged, broker)
                    })?;
                    let content = MessageContent::AmqpTextIds(bytes.clone());
                    let derived = content
                        .derive()
                        .map_err(|error| classify_broker_error(&staged, error.into()))?;
                    let send_input = SendInput::content(&derived, &content);
                    let command = Command::new(
                        namespace.clone(),
                        entity.clone(),
                        issued_at,
                        CommandKind::SendContent { content },
                    );
                    match &resolved_targets[target_idx] {
                        ResolvedTargetPlan::Queue => {
                            let outcome = machine
                                .send(&command, send_input, &mut op_batch)
                                .map_err(|error| classify_broker_error(&staged, error))?;
                            match outcome {
                                CommandOutcome::Sent { sequence } => {
                                    outcomes.push(TransactionOperationOutcome::Sent { sequence });
                                    if deliverable_set.insert(entity.clone()) {
                                        deliverable_entities.push(entity.clone());
                                    }
                                }
                                CommandOutcome::DuplicateSuppressed { sequence } => {
                                    outcomes.push(
                                        TransactionOperationOutcome::DuplicateSuppressed {
                                            sequence,
                                        },
                                    );
                                }
                                _ => {
                                    return Err(GroupTransactionFailure::Fault(
                                        BrokerError::EntityMetadataCorrupt,
                                    ));
                                }
                            }
                        }
                        ResolvedTargetPlan::Topic(topic) => {
                            let (sequence, populated, _) = machine.publish_budgeted_topic(
                                &command,
                                send_input,
                                topic,
                                &staged,
                                true,
                                &mut op_batch,
                            )?;
                            outcomes.push(TransactionOperationOutcome::Published { sequence });
                            for path in populated {
                                if deliverable_set.insert(path.clone()) {
                                    deliverable_entities.push(path);
                                }
                            }
                        }
                        ResolvedTargetPlan::Subscription => {
                            return Err(GroupTransactionFailure::Deterministic(
                                BrokerError::SubscriptionSendNotAllowed,
                            ));
                        }
                    }
                }
                IndexedTransactionOperation::Complete {
                    sequence,
                    lock_token,
                    ..
                } => {
                    if matches!(resolved_targets[target_idx], ResolvedTargetPlan::Topic(_)) {
                        return Err(GroupTransactionFailure::Deterministic(
                            BrokerError::TopicReceiveNotSupported,
                        ));
                    }
                    let command = Command::new(
                        namespace.clone(),
                        entity.clone(),
                        issued_at,
                        CommandKind::Complete {
                            sequence: *sequence,
                            lock_token: *lock_token,
                        },
                    );
                    machine
                        .complete(&command, *sequence, *lock_token, &mut op_batch)
                        .map_err(|error| classify_broker_error(&staged, error))?;
                    outcomes.push(TransactionOperationOutcome::Completed);
                }
            }

            stage_into_overlay(&staged, op_batch)?;
        }

        // Phase 3: Stage Clock once, validate encoded terminal reply + wake
        // hints against the 64 KiB ceiling, and only then emit the batch.
        if staged
            .has_mutations()
            .map_err(|error| GroupTransactionFailure::Fault(error.into()))?
        {
            let mut clock_batch = WriteBatch::default();
            clock_batch.push_put(
                keys::clock(),
                codec::encode(&issued_at)
                    .map_err(|error| GroupTransactionFailure::Fault(error.into()))?,
            );
            stage_into_overlay(&staged, clock_batch)?;
        }

        validate_reply_budget(&staged, &outcomes, &deliverable_entities)?;

        let batch = staged
            .take_batch()
            .map_err(|error| GroupTransactionFailure::Fault(error.into()))?;
        Ok((
            CommandOutcome::TransactionCommitted {
                outcomes,
                deliverable_entities,
            },
            batch,
        ))
    }
}

impl<S: StateStore> StateMachine<S> {
    /// Plans one destination effect with the same bounded topology, routing
    /// and write budgets as a placement-group publication.
    pub(in crate::machine) fn prepare_forwarded_effect(
        &self,
        authority: &PlacementBoundAuthority,
        command: &Command,
        input: SendInput<'_>,
        message_bytes: usize,
    ) -> Result<(DestinationCommitEffect, WriteBatch), GroupTransactionFailure> {
        let staged = BudgetedStaged::new(self.store().clone(), GroupTransactionLimits::DEFAULT);
        let machine = StateMachine::new(staged.clone());
        let placement = authority.placement();
        let mut batch = WriteBatch::default();
        let effect = match authority.kind() {
            EntityBindingKind::Queue => {
                let queue = machine
                    .resolve_transaction_queue(placement, authority)
                    .map_err(|error| classify_placement_error(&staged, error))?;
                check_forwarded_size(message_bytes, queue.config().max_message_bytes)?;
                let sequence = machine
                    .send_forwarded(command, input, &mut batch)
                    .map_err(|error| classify_broker_error(&staged, error))?;
                DestinationCommitEffect::QueueEnqueued { sequence }
            }
            EntityBindingKind::Topic => {
                let topic = machine.resolve_budgeted_topic_plan(
                    placement,
                    authority,
                    &staged,
                    &mut ProgramCache::default(),
                )?;
                check_forwarded_size(message_bytes, topic.config.max_message_bytes)?;
                let (sequence, _, copied_subscriptions) = machine
                    .publish_budgeted_topic(command, input, &topic, &staged, false, &mut batch)?;
                DestinationCommitEffect::TopicPublished {
                    sequence,
                    copied_subscriptions,
                }
            }
            EntityBindingKind::Subscription => {
                return Err(GroupTransactionFailure::Deterministic(
                    BrokerError::SubscriptionSendNotAllowed,
                ));
            }
        };
        stage_into_overlay(&staged, batch)?;
        let batch = staged
            .take_batch()
            .map_err(|error| GroupTransactionFailure::Fault(error.into()))?;
        Ok((effect, batch))
    }
}

fn check_forwarded_size(
    body_bytes: usize,
    maximum_bytes: usize,
) -> Result<(), GroupTransactionFailure> {
    if body_bytes > maximum_bytes {
        return Err(GroupTransactionFailure::Deterministic(
            BrokerError::MessageTooLarge {
                body_bytes,
                maximum_bytes,
            },
        ));
    }
    Ok(())
}

fn stage_into_overlay<S: StateStore>(
    staged: &BudgetedStaged<S>,
    batch: WriteBatch,
) -> Result<(), GroupTransactionFailure> {
    staged.stage(batch).map_err(|error| match error {
        Ok(limit) => {
            GroupTransactionFailure::Deterministic(BrokerError::TransactionBudgetExceeded { limit })
        }
        Err(storage) => GroupTransactionFailure::Fault(storage.into()),
    })
}

fn validate_reply_budget<S: StateStore>(
    staged: &BudgetedStaged<S>,
    outcomes: &[TransactionOperationOutcome],
    deliverable_entities: &[EntityPath],
) -> Result<(), GroupTransactionFailure> {
    let max_reply_bytes = staged
        .budget()
        .lock()
        .map_err(|_| GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into()))?
        .max_reply_bytes();
    let wire_outcomes: Vec<WireOpOutcome> = outcomes.iter().copied().map(Into::into).collect();
    let wire_entities: Vec<&str> = deliverable_entities
        .iter()
        .map(EntityPath::as_str)
        .collect();
    let wire = WireOutcome {
        outcomes: &wire_outcomes,
        deliverable_entities: &wire_entities,
    };
    let mut buffer = vec![0u8; max_reply_bytes];
    let encoded_len = postcard::to_slice(&wire, &mut buffer)
        .map_err(|_| {
            GroupTransactionFailure::Deterministic(BrokerError::TransactionBudgetExceeded {
                limit: TransactionBudgetKind::ReplyBytes,
            })
        })?
        .len();
    let mut budget = staged
        .budget()
        .lock()
        .map_err(|_| GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into()))?;
    budget.charge_reply_bytes(encoded_len).map_err(|limit| {
        GroupTransactionFailure::Deterministic(BrokerError::TransactionBudgetExceeded { limit })
    })
}

impl<S: StateStore> StateMachine<BudgetedStaged<S>> {
    /// Bounded cap+1 topic membership and rule loader enforcing cumulative
    /// topic-member, rule-row, rule-byte, and compilation work ceilings before
    /// unbounded collection, compilation, or copying.
    fn resolve_budgeted_topic_plan(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
        staged: &BudgetedStaged<S>,
        cache: &mut ProgramCache,
    ) -> Result<PreparedTopicState, GroupTransactionFailure> {
        authority
            .require_placement(placement)
            .map_err(|error| classify_placement_error(staged, error))?;
        self.check_explicit_authority_shape(authority, TransactionTargetRole::TopicPublish)
            .map_err(|error| classify_placement_error(staged, error))?;

        let namespace = authority.namespace();
        let owner = authority.owner();
        capacity_fence::check_bound_profile(self.store(), namespace, owner)
            .map_err(map_capacity_fence)
            .map_err(|error| classify_placement_error(staged, error))?;
        self.verify_live_authority_head(authority, Kind::Topic)
            .map_err(|error| classify_placement_error(staged, error))?;
        capacity_fence::check_command(self.store(), namespace, owner)
            .map_err(map_capacity_fence)
            .map_err(|error| classify_placement_error(staged, error))?;

        let (config, _) = self
            .topic_profile(namespace, owner)
            .map_err(TransactionPlacementError::Fault)
            .map_err(|error| classify_placement_error(staged, error))?
            .ok_or_else(|| {
                classify_placement_error(
                    staged,
                    TransactionPlacementError::Fault(BrokerError::TopicTopologyCorrupt),
                )
            })?;
        let forbidden_shadow = owner
            .dead_letter_queue()
            .map_err(|error| classify_broker_error(staged, error.into()))?;
        if self
            .store()
            .get(&keys::queue_config(namespace, &forbidden_shadow))
            .map_err(|error| classify_broker_error(staged, error.into()))?
            .is_some()
        {
            return Err(GroupTransactionFailure::Fault(
                BrokerError::TopicTopologyCorrupt,
            ));
        }

        let remaining_members = staged
            .budget()
            .lock()
            .map_err(|_| {
                GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into())
            })?
            .remaining_topic_members();
        let member_scan_limit = remaining_members
            .saturating_add(1)
            .min(MAX_TOPIC_SUBSCRIPTIONS + 1);
        let member_prefix = keys::topic_subscription_prefix(namespace, owner);
        let member_entries = self
            .store()
            .scan_prefix(&member_prefix, member_scan_limit)
            .map_err(|error| classify_broker_error(staged, error.into()))?;
        if member_entries.len() > MAX_TOPIC_SUBSCRIPTIONS {
            return Err(GroupTransactionFailure::Fault(
                BrokerError::SubscriptionLimitExceeded {
                    maximum: MAX_TOPIC_SUBSCRIPTIONS,
                },
            ));
        }
        if member_entries.len() > remaining_members {
            return Err(GroupTransactionFailure::Deterministic(
                BrokerError::TransactionBudgetExceeded {
                    limit: TransactionBudgetKind::TopicMembers,
                },
            ));
        }
        {
            let mut budget = staged.budget().lock().map_err(|_| {
                GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into())
            })?;
            budget
                .charge_topic_members(member_entries.len())
                .map_err(|limit| {
                    GroupTransactionFailure::Deterministic(BrokerError::TransactionBudgetExceeded {
                        limit,
                    })
                })?;
        }

        let mut subscriptions = Vec::with_capacity(member_entries.len());
        let mut fanout = Vec::with_capacity(member_entries.len());
        let mut total_sql_rules = 0usize;
        let mut has_unsupported_member = false;

        for (member_key, member_value) in member_entries {
            let name = keys::subscription_name_parts(&member_prefix, &member_key).ok_or(
                GroupTransactionFailure::Fault(BrokerError::MalformedIndexKey),
            )?;
            let name = SubscriptionName::new(name)
                .map_err(|_| GroupTransactionFailure::Fault(BrokerError::MalformedIndexKey))?;
            if keys::topic_subscription(namespace, owner, &name) != member_key {
                return Err(GroupTransactionFailure::Fault(
                    BrokerError::MalformedIndexKey,
                ));
            }
            let sub_entity = owner
                .subscription(&name)
                .map_err(|error| classify_broker_error(staged, error.into()))?;
            let dead_letter_on_failure = codec::membership::decode(&sub_entity, &member_value)
                .map_err(|_| GroupTransactionFailure::Fault(BrokerError::TopicTopologyCorrupt))?;

            let backing = self
                .validate_subscription_topology(namespace, &sub_entity, config)
                .map_err(|error| classify_broker_error(staged, error))?;
            capacity_fence::check_command(self.store(), namespace, &sub_entity)
                .map_err(map_capacity_fence)
                .map_err(|error| classify_placement_error(staged, error))?;
            let child_binding = self
                .bind_entity(namespace, &sub_entity)
                .map_err(|error| classify_broker_error(staged, error))?;
            if child_binding.kind() != EntityBindingKind::Subscription
                || child_binding.target() != &sub_entity
                || child_binding.owner() != &sub_entity
            {
                return Err(GroupTransactionFailure::Fault(
                    BrokerError::TopicTopologyCorrupt,
                ));
            }
            let _child_authority = placement
                .bind_authority(child_binding)
                .map_err(|error| classify_placement_error(staged, error))?;

            if backing.requires_session || backing.capacity != QueueCapacity::NonFinite {
                has_unsupported_member = true;
            }

            let remaining_rules = staged
                .budget()
                .lock()
                .map_err(|_| {
                    GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into())
                })?
                .remaining_rule_rows();
            let rule_scan_limit = remaining_rules
                .saturating_add(1)
                .min(MAX_SUBSCRIPTION_RULES + 1);
            let rule_prefix = keys::subscription_rule_prefix(namespace, &sub_entity);
            let rule_entries = self
                .store()
                .scan_prefix(&rule_prefix, rule_scan_limit)
                .map_err(|error| classify_broker_error(staged, error.into()))?;
            if rule_entries.len() > MAX_SUBSCRIPTION_RULES {
                return Err(GroupTransactionFailure::Fault(
                    BrokerError::RuleLimitExceeded {
                        maximum: MAX_SUBSCRIPTION_RULES,
                    },
                ));
            }
            if rule_entries.len() > remaining_rules {
                return Err(GroupTransactionFailure::Deterministic(
                    BrokerError::TransactionBudgetExceeded {
                        limit: TransactionBudgetKind::RuleRows,
                    },
                ));
            }
            {
                let mut budget = staged.budget().lock().map_err(|_| {
                    GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into())
                })?;
                budget
                    .charge_rule_rows(rule_entries.len())
                    .map_err(|limit| {
                        GroupTransactionFailure::Deterministic(
                            BrokerError::TransactionBudgetExceeded { limit },
                        )
                    })?;
            }

            let mut checked_rules = Vec::with_capacity(rule_entries.len());
            for (rule_key, rule_value) in rule_entries {
                let raw_bytes = rule_key.len().checked_add(rule_value.len()).ok_or(
                    GroupTransactionFailure::Deterministic(
                        BrokerError::TransactionBudgetExceeded {
                            limit: TransactionBudgetKind::RuleBytes,
                        },
                    ),
                )?;
                {
                    let mut budget = staged.budget().lock().map_err(|_| {
                        GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into())
                    })?;
                    budget.charge_rule_bytes(raw_bytes).map_err(|limit| {
                        GroupTransactionFailure::Deterministic(
                            BrokerError::TransactionBudgetExceeded { limit },
                        )
                    })?;
                }
                let definition = codec::rule::decode(&rule_value)
                    .map_err(|error| GroupTransactionFailure::Fault(error.into()))?;
                if rule_key != keys::subscription_rule(namespace, &sub_entity, &definition.name) {
                    return Err(GroupTransactionFailure::Fault(
                        BrokerError::EntityMetadataCorrupt,
                    ));
                }
                let program = match &definition.filter {
                    RuleFilter::Sql(filter) => {
                        let compiled = cache.program(filter.expression()).ok_or(
                            GroupTransactionFailure::Fault(BrokerError::EntityMetadataCorrupt),
                        )?;
                        let metrics = compiled.metrics();
                        let compile_work = 1usize
                            .saturating_add(metrics.source_bytes)
                            .saturating_add(metrics.tokens)
                            .saturating_add(metrics.nodes);
                        let mut budget = staged.budget().lock().map_err(|_| {
                            GroupTransactionFailure::Fault(
                                storage::StorageError::LockPoisoned.into(),
                            )
                        })?;
                        budget.charge_filter_work(compile_work).map_err(|limit| {
                            GroupTransactionFailure::Deterministic(
                                BrokerError::TransactionBudgetExceeded { limit },
                            )
                        })?;
                        Some(compiled)
                    }
                    filter => {
                        if filter.canonicalized().map_err(|_| {
                            GroupTransactionFailure::Fault(BrokerError::EntityMetadataCorrupt)
                        })? != *filter
                        {
                            return Err(GroupTransactionFailure::Fault(
                                BrokerError::EntityMetadataCorrupt,
                            ));
                        }
                        None
                    }
                };
                let action = match &definition.action {
                    Some(action) => {
                        let compiled = cache.action(action.expression()).ok_or(
                            GroupTransactionFailure::Fault(BrokerError::EntityMetadataCorrupt),
                        )?;
                        let metrics = compiled.metrics();
                        let compile_work = 1usize
                            .saturating_add(metrics.source_bytes)
                            .saturating_add(metrics.tokens)
                            .saturating_add(metrics.statements);
                        let mut budget = staged.budget().lock().map_err(|_| {
                            GroupTransactionFailure::Fault(
                                storage::StorageError::LockPoisoned.into(),
                            )
                        })?;
                        budget.charge_filter_work(compile_work).map_err(|limit| {
                            GroupTransactionFailure::Deterministic(
                                BrokerError::TransactionBudgetExceeded { limit },
                            )
                        })?;
                        Some(compiled)
                    }
                    None => None,
                };
                if definition.action.is_some() || matches!(definition.filter, RuleFilter::Sql(_)) {
                    total_sql_rules = total_sql_rules.saturating_add(1);
                    if total_sql_rules > MAX_TOPIC_SQL_RULES {
                        return Err(GroupTransactionFailure::Fault(
                            BrokerError::EntityMetadataCorrupt,
                        ));
                    }
                }
                checked_rules.push((definition, program, action));
            }

            let compiled = CompiledRules::new(checked_rules, dead_letter_on_failure)
                .map_err(|error| classify_broker_error(staged, error))?;
            subscriptions.push(sub_entity);
            fanout.push((backing, compiled));
        }

        if has_unsupported_member {
            return Err(GroupTransactionFailure::Deterministic(
                BrokerError::TransactionUnsupportedProfile,
            ));
        }

        Ok(PreparedTopicState {
            config,
            subscriptions,
            fanout,
        })
    }

    fn publish_budgeted_topic(
        &self,
        command: &Command,
        input: SendInput<'_>,
        topic: &PreparedTopicState,
        staged: &BudgetedStaged<S>,
        deduplicate: bool,
        batch: &mut WriteBatch,
    ) -> Result<(SequenceNumber, Vec<EntityPath>, usize), GroupTransactionFailure> {
        validate_topic_input(&topic.config, &input, false)
            .map_err(|error| classify_broker_error(staged, error))?;
        let properties =
            filter_properties(&input).map_err(|error| classify_broker_error(staged, error))?;

        let mut history = WriteBatch::default();
        let stored = !deduplicate
            || self
                .stage_topic_duplicate_history(
                    command,
                    &topic.config,
                    [input.message_id],
                    &mut history,
                )
                .map_err(|error| classify_broker_error(staged, error))?[0];

        let mut counters = self
            .load_counters(command)
            .map_err(|error| classify_broker_error(staged, error))?;
        let sequence = reserve_sequence(&mut counters)
            .map_err(|error| classify_broker_error(staged, error))?;

        let mut populated = vec![false; topic.subscriptions.len()];
        let mut dead_lettered = vec![false; topic.subscriptions.len()];

        let mut copies = 0;
        if stored {
            let topic_lifetime = effective_time_to_live(
                input.time_to_live_millis,
                topic.config.default_time_to_live_millis,
            );
            let record = message_record(command, input, sequence, topic_lifetime);
            let plan = {
                let mut budget = staged.budget().lock().map_err(|_| {
                    GroupTransactionFailure::Fault(storage::StorageError::LockPoisoned.into())
                })?;
                plan_copies_budgeted(
                    &record,
                    &properties,
                    &topic.fanout,
                    topic_lifetime,
                    &mut counters,
                    &mut budget,
                )
            }
            .map_err(|error| classify_broker_error(staged, error))?;
            copies = plan.len();
            for mutation in history.into_mutations() {
                match mutation {
                    storage::Mutation::Put { key, value } => batch.push_put(key, value),
                    storage::Mutation::Delete { key } => batch.push_delete(key),
                }
            }
            stage_copies(
                command,
                &record,
                &topic.subscriptions,
                plan,
                &mut populated,
                &mut dead_lettered,
                batch,
            )
            .map_err(|error| classify_broker_error(staged, error))?;
        }

        batch.push_put(
            keys::queue_counters(&command.namespace, &command.entity),
            codec::encode(&counters)
                .map_err(|error| classify_broker_error(staged, error.into()))?,
        );
        let entities = populated_entities(&topic.subscriptions, &populated, &dead_lettered)
            .map_err(|error| classify_broker_error(staged, error))?;
        Ok((sequence, entities, copies))
    }
}
