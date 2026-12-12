//! The deterministic broker state machine.
//!
//! Ordinary application and the opt-in indexed writer share private batch
//! preparation. It reads the records a command touches and folds every resulting
//! change into a single [`WriteBatch`], which the caller commits atomically.
//! A command therefore either takes effect completely or not at all, and two
//! replicas applying the same command in the same order reach byte-identical state.
//!
//! Nothing here reads a clock, generates a random value, or performs I/O beyond
//! the injected store.

mod admin_catalog;
#[cfg(feature = "capacity-conservation-test-support")]
pub(crate) mod capacity;
#[cfg(test)]
mod capacity_fence_tests;
mod catalog;
mod deferred;
mod duplicate;
mod expiry;
pub(crate) mod forwarding;
mod incarnations;
mod patch;
mod peek;
mod retirement;
mod rules;
mod scheduling;
mod send;
mod topic;
mod topic_routing;
mod topic_scheduling;
mod topic_updates;
mod transaction;

use serde::de::DeserializeOwned;
use storage::{StateStore, WriteBatch};

use crate::{
    AcceptedSession, BrokerError, Command, CommandKind, CommandOutcome, DeadLetterInfo,
    DeadLetterReason, Delivery, DeliveryLock, DeliveryOrigin, EntityBinding, EntityPath, LockToken,
    MessageContent, MessageRecord, MessageRecordFormat, MessageState, NamespaceName, QueueConfig,
    QueueConfigUpdate, QueueCounters, ReceiveMode, SequenceNumber, SessionHold, SessionId,
    SessionLock, SessionRecord, Timestamp, codec, keys, topic_accounting::TopicOwner,
};

use self::incarnations::Kind;
use self::patch::ContentRewrite;
use self::send::SendInput;

pub use self::admin_catalog::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogError, AdminCatalogKind, AdminCatalogPage,
    AdminQueue, AdminSubscription, AdminTopic, MAX_ADMIN_CATALOG_PAGE, MAX_ADMIN_CATALOG_SCAN,
};
pub use self::forwarding::{
    DestinationAcknowledgement, DestinationChargeRule, DestinationCommitEffect,
    DestinationCommitProof, DestinationDeliveryOutcome, DestinationDeliveryStatus,
    DestinationQuotaCharge, DestinationQuotaOwnership, DestinationRetryableRefusal,
    DestinationTerminalRefusal, DuplicateDeliveryQuotaRule, ForwardingAtomicityRequirement,
    ForwardingCompletionError, ForwardingDeliveryGuarantee, ForwardingDestinationRole,
    ForwardingOperationId, ForwardingPlacementError, ForwardingPlan, ForwardingQuotaAccount,
    ForwardingQuotaError, ForwardingQuotaOwner, ForwardingQuotaOwnership, ForwardingRequest,
    ForwardingSide, ForwardingSourceRole, ForwardingTopology, MAX_FORWARDING_HOPS,
    ResolvedForwardingDestination, ResolvedForwardingSource, SourceCompletionDecision,
    SourceOutboxChargeRule, SourceOutboxReleaseRule, SourceQuotaOwnership,
    VerifiedSourceCompletion, check_forwarding_hop_count, plan_cross_placement_forwarding,
    reject_forwarding_in_atomic_transaction_amqp, require_same_placement_atomic_scope,
};
pub(crate) use self::incarnations::{decode_catalog_head, decode_catalog_owner};
pub use self::peek::{MAX_PEEK_BATCH, MAX_PEEK_SCAN};
pub(crate) use self::retirement::is_retirement_path;
pub use self::retirement::{MAX_RETIREMENT_KEYS, RetirementCursor};
pub(crate) use self::transaction::GroupTransactionFailure;
pub use self::transaction::{
    GroupTransactionBuildError, GroupTransactionError, GroupTransactionLimits,
    GroupTransactionUsage, IndexedTransactionOperation, InheritedShadowPlacement,
    InheritedSubscriptionTarget, MAX_GROUP_TRANSACTION_AMQP_BYTES,
    MAX_GROUP_TRANSACTION_FANOUT_COPIES, MAX_GROUP_TRANSACTION_FILTER_WORK,
    MAX_GROUP_TRANSACTION_KEY_VISITS, MAX_GROUP_TRANSACTION_MUTATION_BYTES,
    MAX_GROUP_TRANSACTION_MUTATIONS, MAX_GROUP_TRANSACTION_OPERATIONS,
    MAX_GROUP_TRANSACTION_READ_BYTES, MAX_GROUP_TRANSACTION_REPLY_BYTES,
    MAX_GROUP_TRANSACTION_RULE_BYTES, MAX_GROUP_TRANSACTION_RULE_ROWS,
    MAX_GROUP_TRANSACTION_TARGETS, MAX_GROUP_TRANSACTION_TOPIC_MEMBERS, MAX_TRANSACTION_OPERATIONS,
    MAX_TRANSACTION_SEND_BYTES, PlacementBoundAuthority, PlacementGroupTransaction,
    PlacementTransactionOperation, QueueTransaction, ResolvedQueueTarget,
    ResolvedSubscriptionTarget, ResolvedTopicTarget, ResolvedTransactionTarget,
    TransactionBudgetKind, TransactionError, TransactionOperation, TransactionPlacement,
    TransactionPlacementError, TransactionTargetRole, parse_canonical_subscription_path,
    validate_transaction_amqp_bytes,
};

/// Ready entries a single receive may walk past while discarding expired
/// messages. Bounds the work one command performs so a large backlog of
/// expired messages cannot stall the group.
const MAX_RECEIVE_SCAN: usize = 32;

/// Sequence numbers accepted by one atomic deferred receive.
///
/// This matches the receiving-link in-flight bound and prevents one management
/// request from constructing an unbounded storage batch.
pub const MAX_DEFERRED_RECEIVE_BATCH: usize = 32;

/// Index entries a single timer sweep may process. A sweep that reports this
/// many may have more waiting, so the worker proposes another command.
pub const TIMER_SCAN_LIMIT: usize = 256;

/// Sessions one acceptance may examine before giving up. A queue whose first
/// `MAX_SESSION_SCAN` sessions are all held reports none available rather than
/// walking an unbounded number of them, and the receiver retries.
const MAX_SESSION_SCAN: usize = 32;

#[derive(Clone, Debug)]
pub struct StateMachine<S> {
    store: S,
    topic_accounting: Option<TopicOwner>,
    pub(crate) single_topic_activation: bool,
    #[cfg(feature = "capacity-conservation-test-support")]
    capacity: Option<capacity::TransitionContext>,
}

struct HeldDelivery {
    record: MessageRecord,
    check_at: Timestamp,
    origin: DeliveryOrigin,
    session_deadline: Option<Timestamp>,
}

// Only the post-reader creation guards mint capacity origins; public callers erase them.
#[derive(Debug)]
pub(crate) enum PreparationFailure {
    #[cfg(feature = "capacity-conservation-test-support")]
    HealthyRetainedCapacity {
        committed: u64,
        limit: u64,
    },
    Ordinary(BrokerError),
    HealthyRuleCapacity,
    HealthySqlRuleCapacity,
    HealthySubscriptionCapacity,
}

impl PreparationFailure {
    pub(crate) fn into_broker(self) -> BrokerError {
        match self {
            #[cfg(feature = "capacity-conservation-test-support")]
            Self::HealthyRetainedCapacity { committed, limit } => {
                BrokerError::RetainedCapacityExceeded { committed, limit }
            }
            Self::Ordinary(error) => error,
            Self::HealthyRuleCapacity => BrokerError::RuleLimitExceeded {
                maximum: crate::MAX_SUBSCRIPTION_RULES,
            },
            Self::HealthySqlRuleCapacity => BrokerError::SqlRuleLimitExceeded {
                maximum: crate::MAX_TOPIC_SQL_RULES,
            },
            Self::HealthySubscriptionCapacity => BrokerError::SubscriptionLimitExceeded {
                maximum: crate::MAX_TOPIC_SUBSCRIPTIONS,
            },
        }
    }
}

impl From<BrokerError> for PreparationFailure {
    fn from(error: BrokerError) -> Self {
        Self::Ordinary(error)
    }
}

impl From<storage::StorageError> for PreparationFailure {
    fn from(error: storage::StorageError) -> Self {
        Self::Ordinary(error.into())
    }
}

impl From<crate::CodecError> for PreparationFailure {
    fn from(error: crate::CodecError) -> Self {
        Self::Ordinary(error.into())
    }
}

impl<S: StateStore> StateMachine<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            topic_accounting: None,
            single_topic_activation: false,
            #[cfg(feature = "capacity-conservation-test-support")]
            capacity: None,
        }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub(crate) fn with_topic_accounting(mut self, owner: &TopicOwner) -> Self {
        self.topic_accounting = Some(owner.clone());
        self
    }

    /// Applies one replicated command.
    ///
    /// The caller must serialize preparation and commit against all writers to
    /// this store, including other machine handles.
    ///
    /// On error nothing is written, so a rejection leaves state untouched on
    /// every replica.
    pub fn apply(&self, command: &Command) -> Result<CommandOutcome, BrokerError> {
        let (outcome, batch) = self
            .prepare(command)
            .map_err(PreparationFailure::into_broker)?;
        if !batch.is_empty() {
            self.store.apply(batch)?;
        }
        Ok(outcome)
    }

    pub(crate) fn prepare(
        &self,
        command: &Command,
    ) -> Result<(CommandOutcome, WriteBatch), PreparationFailure> {
        crate::capacity_fence::check_command(&self.store, &command.namespace, &command.entity)?;
        if matches!(
            command.kind,
            CommandKind::BeginEntityRetirement | CommandKind::ReceiveUnderSessionLock { .. }
        ) {
            return Err(BrokerError::InvalidEntityBinding.into());
        }
        self.prepare_unfenced(command)
    }

    // Shared unchanged handler dispatcher, kept below the capacity preflight.
    // Tests exercise this boundary as a pre-ledger writer with the V1..V3 codecs.
    fn prepare_unfenced(
        &self,
        command: &Command,
    ) -> Result<(CommandOutcome, WriteBatch), PreparationFailure> {
        self.prepare_command(command, None)
    }

    fn prepare_command(
        &self,
        command: &Command,
        binding: Option<&EntityBinding>,
    ) -> Result<(CommandOutcome, WriteBatch), PreparationFailure> {
        self.check_issued_at(command.issued_at)?;
        let mut batch = WriteBatch::default();
        let operation = match &command.kind {
            CommandKind::SessionDelivery(delivery) => delivery.operation(),
            kind => kind,
        };
        let outcome = match operation {
            CommandKind::CreateQueue { config } => {
                self.create_queue(command, *config, &mut batch)?
            }
            CommandKind::CreateTopic { config } => {
                self.create_topic(command, *config, &mut batch)?
            }
            CommandKind::CreateSubscription { name, config } => {
                self.create_subscription(command, name, *config, &mut batch)?
            }
            CommandKind::CreateRule { name, filter } => {
                self.create_rule(command, name, filter, None, &mut batch)?
            }
            CommandKind::CreateRuleWithAction {
                name,
                filter,
                action,
            } => self.create_rule(command, name, filter, Some(action), &mut batch)?,
            CommandKind::DeleteRule { name } => self.delete_rule(command, name, &mut batch)?,
            CommandKind::ListRules { skip, max_rules } => {
                self.list_rules(command, *skip, *max_rules)?
            }
            CommandKind::Send {
                message_id,
                body,
                time_to_live_millis,
                session_id,
                scheduled_enqueue_at,
                envelope,
            } => {
                let input = SendInput {
                    message_id,
                    body,
                    time_to_live_millis: *time_to_live_millis,
                    session_id: session_id.as_ref(),
                    scheduled_enqueue_at: *scheduled_enqueue_at,
                    envelope: envelope.as_ref(),
                    format: MessageRecordFormat::V1,
                };
                if self
                    .topic_config(&command.namespace, &command.entity)?
                    .is_some()
                {
                    self.publish(command, &[input], &mut batch)?
                } else {
                    self.send(command, input, &mut batch)?
                }
            }
            CommandKind::SendBatch { messages } => {
                let inputs = messages.iter().map(SendInput::from).collect::<Vec<_>>();
                self.send_inputs(command, &inputs, &mut batch)?
            }
            CommandKind::SendContent { content } => {
                let input = content.derive().map_err(BrokerError::from)?;
                let input = SendInput::content(&input, content);
                if self
                    .topic_config(&command.namespace, &command.entity)?
                    .is_some()
                {
                    self.publish(command, &[input], &mut batch)?
                } else {
                    self.send(command, input, &mut batch)?
                }
            }
            CommandKind::SendContentBatch { messages }
            | CommandKind::PublishSessionContent { messages } => {
                // Every child derives before any state is read, against one
                // shared command-wide projection budget, so one invalid or
                // over-budget child refuses the whole batch with no effects.
                let derived = MessageContent::derive_batch(messages).map_err(BrokerError::from)?;
                let inputs = derived
                    .iter()
                    .zip(messages)
                    .map(|(input, content)| SendInput::content(input, content))
                    .collect::<Vec<_>>();
                if matches!(operation, CommandKind::PublishSessionContent { .. }) {
                    self.publish(command, &inputs, &mut batch)?
                } else {
                    self.send_inputs(command, &inputs, &mut batch)?
                }
            }
            CommandKind::CancelScheduled { sequences } => {
                if self.topic_exists(command)? {
                    self.cancel_topic_scheduled(command, sequences, &mut batch)?
                } else {
                    self.cancel_scheduled(command, sequences, &mut batch)?
                }
            }
            CommandKind::Peek {
                from_sequence,
                max_messages,
                session,
            } => self.peek(command, *from_sequence, *max_messages, session.as_ref())?,
            CommandKind::Receive {
                mode,
                lock_duration_millis,
                session,
            } => self.receive(
                command,
                *mode,
                *lock_duration_millis,
                session.as_ref(),
                &mut batch,
            )?,
            CommandKind::Complete {
                sequence,
                lock_token,
            } => self.complete(command, *sequence, *lock_token, &mut batch)?,
            CommandKind::Abandon {
                sequence,
                lock_token,
                replacement_envelope,
            } => self.abandon(
                command,
                *sequence,
                *lock_token,
                ContentRewrite::Replace(replacement_envelope.as_ref()),
                &mut batch,
            )?,
            CommandKind::AbandonWithPatch {
                sequence,
                lock_token,
                patch,
            } => self.abandon(
                command,
                *sequence,
                *lock_token,
                ContentRewrite::Patch(patch),
                &mut batch,
            )?,
            CommandKind::Defer {
                sequence,
                lock_token,
                replacement_envelope,
            } => self.defer(
                command,
                *sequence,
                *lock_token,
                ContentRewrite::Replace(replacement_envelope.as_ref()),
                &mut batch,
            )?,
            CommandKind::DeferWithPatch {
                sequence,
                lock_token,
                patch,
            } => self.defer(
                command,
                *sequence,
                *lock_token,
                ContentRewrite::Patch(patch),
                &mut batch,
            )?,
            CommandKind::ReceiveDeferred {
                sequences,
                mode,
                lock_duration_millis,
                session,
            } => self.receive_deferred(
                command,
                sequences,
                *mode,
                *lock_duration_millis,
                session.as_ref(),
                &mut batch,
            )?,
            CommandKind::ReceiveUnderSessionLock {
                session,
                deferred_sequences,
            } => match deferred_sequences {
                Some(sequences) => self.receive_deferred(
                    command,
                    sequences,
                    ReceiveMode::PeekLock,
                    None,
                    Some(session),
                    &mut batch,
                )?,
                None => self.receive(
                    command,
                    ReceiveMode::PeekLock,
                    None,
                    Some(session),
                    &mut batch,
                )?,
            },
            CommandKind::DeadLetter {
                sequence,
                lock_token,
                reason,
                description,
                replacement_envelope,
            } => self.dead_letter(
                command,
                *sequence,
                *lock_token,
                reason,
                description,
                ContentRewrite::Replace(replacement_envelope.as_ref()),
                &mut batch,
            )?,
            CommandKind::DeadLetterWithPatch {
                sequence,
                lock_token,
                reason,
                description,
                patch,
            } => self.dead_letter(
                command,
                *sequence,
                *lock_token,
                reason,
                description,
                ContentRewrite::Patch(patch),
                &mut batch,
            )?,
            CommandKind::RenewLock {
                sequence,
                lock_token,
                lock_duration_millis,
            } => self.renew_lock(
                command,
                *sequence,
                *lock_token,
                *lock_duration_millis,
                &mut batch,
            )?,
            CommandKind::AcceptSession {
                session_id,
                lock_duration_millis,
            } => self.accept_session(
                command,
                session_id.as_ref(),
                *lock_duration_millis,
                &mut batch,
            )?,
            CommandKind::ReleaseSession { session } => {
                self.release_session(command, session, &mut batch)?
            }
            CommandKind::RenewSessionLock {
                session,
                lock_duration_millis,
            } => self.renew_session_lock(command, session, *lock_duration_millis, &mut batch)?,
            CommandKind::SetSessionState { session, state } => {
                self.set_session_state(command, session, state, &mut batch)?
            }
            CommandKind::GetSessionState { session } => self.get_session_state(command, session)?,
            CommandKind::ExpireLocks => self.expire_locks(command, &mut batch)?,
            CommandKind::ExpireMessages => self.expire_messages(command, &mut batch)?,
            CommandKind::ExpireSessionLocks => self.expire_session_locks(command, &mut batch)?,
            CommandKind::ActivateScheduled => {
                if self.topic_exists(command)? {
                    self.activate_topic_scheduled(command, &mut batch)?
                } else {
                    self.activate_scheduled(command, &mut batch)?
                }
            }
            CommandKind::ExpireDuplicateHistory => {
                self.expire_duplicate_history(command, &mut batch)?
            }
            CommandKind::UpdateQueue { update } => {
                self.update_queue(command, *update, &mut batch)?
            }
            CommandKind::UpdateTopic { update } => {
                self.update_topic(command, *update, &mut batch)?
            }
            CommandKind::UpdateSubscription { name, update } => {
                self.update_subscription(command, name, *update, &mut batch)?
            }
            CommandKind::BeginEntityRetirement => self.begin_retirement(
                command,
                binding.ok_or(BrokerError::InvalidEntityBinding)?,
                &mut batch,
            )?,
            CommandKind::ContinueEntityRetirement { generation } => {
                self.continue_retirement(command, *generation, &mut batch)?
            }
            CommandKind::SessionDelivery(_) => {
                unreachable!("delivery operation is already unwrapped")
            }
        };

        Self::stage_applied_time(command.issued_at, &mut batch)?;
        Ok((outcome, batch))
    }

    fn check_issued_at(&self, issued_at: Timestamp) -> Result<(), BrokerError> {
        let last_applied = self.last_applied_time()?;
        if issued_at < last_applied {
            return Err(BrokerError::ClockRegression {
                last_applied,
                proposed: issued_at,
            });
        }
        Ok(())
    }

    fn stage_applied_time(issued_at: Timestamp, batch: &mut WriteBatch) -> Result<(), BrokerError> {
        // A command that changed nothing commits nothing. The clock advance is
        // bookkeeping for the mutations alongside it, and committing it alone
        // would turn every empty receive and every idle timer sweep into a
        // durable write — an fsync apiece on the durable backend. Skipping is
        // deterministic: every replica computes the same empty batch, so every
        // replica skips the same commands.
        if !batch.is_empty() {
            // Advancing the clock in the same batch keeps the applied timestamp
            // and the state it produced consistent under a crash.
            batch.push_put(keys::clock(), codec::encode(&issued_at)?);
        }
        Ok(())
    }

    // ---- reads -------------------------------------------------------------

    pub fn last_applied_time(&self) -> Result<Timestamp, BrokerError> {
        Ok(self.read(&keys::clock())?.unwrap_or(Timestamp::UNIX_EPOCH))
    }

    /// Reads the raw committed namespace policy bytes at tag `0x17` (if any).
    pub fn namespace_policy_bytes(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Option<Vec<u8>>, BrokerError> {
        Ok(self.store.get(&keys::namespace_policy(namespace))?)
    }

    pub fn message(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        sequence: SequenceNumber,
    ) -> Result<Option<MessageRecord>, BrokerError> {
        self.read_message(&keys::message(namespace, entity, sequence))
    }

    fn selected_message(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        key: &[u8],
        value: &[u8],
    ) -> Result<MessageRecord, BrokerError> {
        let record = self
            .message(&command.namespace, &command.entity, sequence)?
            .ok_or(BrokerError::DanglingIndexEntry { sequence })?;
        // Validate only selected rows, using the primary already loaded for
        // the transition. Prefetched future timers need no primary reads.
        if let Some(owner) = &self.topic_accounting {
            owner
                .validate_selected_index(&command.entity, key, value, &record)
                .map_err(|error| storage::StorageError::CorruptMetadata {
                    detail: error.to_string(),
                })?;
        }
        Ok(record)
    }

    pub fn dead_lettered_message(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        sequence: SequenceNumber,
    ) -> Result<Option<MessageRecord>, BrokerError> {
        self.message(namespace, &entity.dead_letter_queue()?, sequence)
    }

    /// The stored state of one session. `None` means the session has never been
    /// locked or given state, which is indistinguishable from one that was.
    pub fn session(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        session_id: &SessionId,
    ) -> Result<Option<SessionRecord>, BrokerError> {
        self.read(&keys::session(namespace, entity, session_id))
    }

    /// The opaque state stored alongside a session, empty when it has none.
    pub fn session_state(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        session_id: &SessionId,
    ) -> Result<Vec<u8>, BrokerError> {
        Ok(self
            .session(namespace, entity, session_id)?
            .map(|record| record.state)
            .unwrap_or_default())
    }

    pub fn session_ready_sequences(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        session_id: &SessionId,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, BrokerError> {
        self.index_sequences(
            &keys::session_ready_prefix(namespace, entity, session_id),
            limit,
        )
    }

    pub fn ready_sequences(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, BrokerError> {
        self.index_sequences(&keys::ready_prefix(namespace, entity), limit)
    }

    /// Deferred sequences remain entity-local but outside the ordinary ready
    /// index until explicitly requested.
    pub fn deferred_sequences(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, BrokerError> {
        self.index_sequences(&keys::deferred_prefix(namespace, entity), limit)
    }

    /// Scheduled placeholder sequences, ordered by requested enqueue time.
    pub fn scheduled_sequences(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, BrokerError> {
        self.index_sequences(&keys::scheduled_prefix(namespace, entity), limit)
    }

    /// Sequences ready in the entity's dead-letter queue, in order.
    pub fn dead_lettered_sequences(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, BrokerError> {
        self.ready_sequences(namespace, &entity.dead_letter_queue()?, limit)
    }

    fn index_sequences(
        &self,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, BrokerError> {
        self.store
            .scan_prefix(prefix, limit)?
            .iter()
            .map(|(key, _)| keys::trailing_sequence(key).ok_or(BrokerError::MalformedIndexKey))
            .collect()
    }

    fn read<T: DeserializeOwned>(&self, key: &[u8]) -> Result<Option<T>, BrokerError> {
        match self.store.get(key)? {
            Some(bytes) => Ok(Some(codec::decode(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Reads the complete durable message representation.
    fn read_message(&self, key: &[u8]) -> Result<Option<MessageRecord>, BrokerError> {
        match self.store.get(key)? {
            Some(bytes) => Ok(Some(MessageRecord::decode(&bytes)?)),
            None => Ok(None),
        }
    }

    fn load_session(
        &self,
        command: &Command,
        session_id: &SessionId,
    ) -> Result<SessionRecord, BrokerError> {
        Ok(self
            .session(&command.namespace, &command.entity, session_id)?
            .unwrap_or_default())
    }

    /// The index a ready message sits in: its own session's on a session queue,
    /// and the entity-wide ready index otherwise.
    fn ready_key(&self, command: &Command, record: &MessageRecord) -> Vec<u8> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        match &record.session_id {
            Some(session_id) => keys::session_ready(namespace, entity, session_id, record.sequence),
            None => keys::ready(namespace, entity, record.sequence),
        }
    }

    fn load_config(&self, command: &Command) -> Result<QueueConfig, BrokerError> {
        match self.queue_config(&command.namespace, &command.entity)? {
            Some(config) => Ok(config),
            None if self
                .topic_config(&command.namespace, &command.entity)?
                .is_some() =>
            {
                Err(BrokerError::TopicReceiveNotSupported)
            }
            None => Err(BrokerError::QueueNotFound),
        }
    }

    fn load_counters(&self, command: &Command) -> Result<QueueCounters, BrokerError> {
        Ok(self
            .read(&keys::queue_counters(&command.namespace, &command.entity))?
            .unwrap_or_default())
    }

    fn load_message(
        &self,
        command: &Command,
        sequence: SequenceNumber,
    ) -> Result<MessageRecord, BrokerError> {
        self.message(&command.namespace, &command.entity, sequence)?
            .ok_or(BrokerError::MessageNotFound { sequence })
    }

    // ---- handlers ----------------------------------------------------------

    fn create_queue(
        &self,
        command: &Command,
        config: QueueConfig,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        if command.entity.is_dead_letter_queue() {
            return Err(BrokerError::DeadLetterQueueIsReserved);
        }
        if command.entity.is_subscription() || command.entity.is_management() {
            return Err(BrokerError::EntityPathReserved);
        }
        let key = keys::queue_config(&command.namespace, &command.entity);
        if self.store.get(&key)?.is_some() {
            return Err(BrokerError::QueueAlreadyExists);
        }
        if self
            .store
            .get(&keys::topic_config(&command.namespace, &command.entity))?
            .is_some()
        {
            return Err(BrokerError::EntityAlreadyExists);
        }
        let config = config.validate()?;

        // Every queue casts a dead-letter shadow: a queue with the same limits
        // that ignores lifetimes and sessions and never dead-letters again.
        // Failing here, rather than at the first dead-lettering, is why a
        // parent whose shadow path would be too long cannot be created.
        let dead_letter_queue = command.entity.dead_letter_queue()?;
        let shadow = config.dead_letter_shadow();
        if self
            .store
            .get(&keys::queue_config(&command.namespace, &dead_letter_queue))?
            .is_some()
            || self
                .store
                .get(&keys::topic_config(&command.namespace, &dead_letter_queue))?
                .is_some()
        {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        self.stage_new_owner(&command.namespace, &command.entity, Kind::Queue, batch)?;
        batch.push_put(key, codec::queue::encode(&config)?);
        batch.push_put(
            keys::queue_config(&command.namespace, &dead_letter_queue),
            codec::queue::encode(&shadow)?,
        );
        Ok(CommandOutcome::QueueCreated)
    }

    fn update_queue(
        &self,
        command: &Command,
        update: QueueConfigUpdate,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        if command.entity.is_dead_letter_queue() {
            return Err(BrokerError::DeadLetterQueueIsReserved);
        }
        if command.entity.is_subscription() || command.entity.is_management() {
            return Err(BrokerError::EntityPathReserved);
        }
        let parent_key = keys::queue_config(&command.namespace, &command.entity);
        let Some(raw) = self.store.get(&parent_key)? else {
            return if self
                .store
                .get(&keys::entity_metadata(&command.namespace, &command.entity))?
                .is_some()
                && self
                    .store
                    .get(&keys::topic_config(&command.namespace, &command.entity))?
                    .is_none()
            {
                Err(BrokerError::EntityMetadataCorrupt)
            } else {
                Err(BrokerError::QueueNotFound)
            };
        };
        self.require_queue_owner(&command.namespace, &command.entity)?;
        let current = codec::queue::decode(&raw).map_err(|_| BrokerError::EntityMetadataCorrupt)?;
        current
            .validate()
            .map_err(|_| BrokerError::EntityMetadataCorrupt)?;
        if codec::queue::encode(&current)? != raw {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        let shadow_key =
            keys::queue_config(&command.namespace, &command.entity.dead_letter_queue()?);
        let shadow = current.dead_letter_shadow();
        if self.store.get(&shadow_key)? != Some(codec::queue::encode(&shadow)?) {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        let updated = update.apply(current)?;
        let updated_shadow = updated.dead_letter_shadow();
        // Validate the complete patch and both existing profiles before staging
        // anything; owner heads and every data/index key remain untouched.
        if updated != current {
            batch.push_put(parent_key, codec::queue::encode(&updated)?);
        }
        if updated_shadow != shadow {
            batch.push_put(shadow_key, codec::queue::encode(&updated_shadow)?);
        }
        Ok(CommandOutcome::QueueUpdated)
    }

    fn receive(
        &self,
        command: &Command,
        mode: ReceiveMode,
        lock_duration_millis: Option<u64>,
        session: Option<&SessionHold>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let config = self.load_config(command)?;
        require_session_agreement(&config, session.is_some())?;
        let namespace = &command.namespace;
        let entity = &command.entity;

        // A session receiver only ever sees its own session's messages, and only
        // for as long as it holds the session.
        let session_lock = self.receiving_session_lock(command, session)?;
        let ready_prefix = match session {
            Some(hold) => keys::session_ready_prefix(namespace, entity, &hold.session_id),
            None => keys::ready_prefix(namespace, entity),
        };
        let ready = self.store.scan_prefix(&ready_prefix, MAX_RECEIVE_SCAN)?;

        for (key, value) in ready {
            let sequence = keys::trailing_sequence(&key).ok_or(BrokerError::MalformedIndexKey)?;
            let mut record = self.selected_message(command, sequence, &key, &value)?;

            // A timer sweep normally reaps these, but a receive must never hand
            // out a message whose lifetime has already elapsed.
            if record.is_expired_at(command.issued_at) {
                self.expire_message(command, &config, record, EXPIRED_DESCRIPTION, batch)?;
                continue;
            }

            record.delivery_count = record.delivery_count.saturating_add(1);
            let delivery_count = record.delivery_count;
            let ready_key = self.ready_key(command, &record);

            let lock = match mode {
                ReceiveMode::PeekLock => {
                    let mut counters = self.load_counters(command)?;
                    let token = LockToken::new(counters.next_lock_token);
                    counters.next_lock_token = counters
                        .next_lock_token
                        .checked_add(1)
                        .ok_or(BrokerError::LockTokenExhausted)?;

                    let lock_duration_millis =
                        lock_duration_millis.unwrap_or(config.lock_duration_millis);
                    let lock = Self::take_delivery_lock(
                        command,
                        &mut record,
                        token,
                        lock_duration_millis,
                        DeliveryOrigin::Ready,
                        session_lock,
                    );

                    batch.push_delete(ready_key.clone());
                    // TTL does not invalidate a live lock. The expiry index is
                    // restored on abandon/lock expiry, or discarded on a
                    // successful settlement.
                    if let Some(expires_at) = record.expires_at {
                        batch.push_delete(keys::expiry(namespace, entity, expires_at, sequence));
                    }
                    batch.push_put(
                        keys::message(namespace, entity, sequence),
                        codec::message::encode(&record)?,
                    );
                    batch.push_put(
                        keys::lock(namespace, entity, lock.locked_until, sequence),
                        Vec::new(),
                    );
                    batch.push_put(
                        keys::queue_counters(namespace, entity),
                        codec::encode(&counters)?,
                    );
                    Some(lock)
                }
                // At-most-once: the deletion commits before the transfer, so a
                // client that never receives the reply loses this delivery.
                ReceiveMode::ReceiveAndDelete => {
                    batch.push_delete(ready_key.clone());
                    batch.push_delete(keys::message(namespace, entity, sequence));
                    if let Some(expires_at) = record.expires_at {
                        batch.push_delete(keys::expiry(namespace, entity, expires_at, sequence));
                    }
                    None
                }
            };

            return Ok(CommandOutcome::Received(Some(Delivery {
                sequence,
                message_id: record.message_id,
                body: record.body,
                enqueued_at: record.enqueued_at,
                expires_at: record.expires_at,
                scheduled_enqueue_at: record.scheduled_enqueue_at,
                delivery_count,
                origin: DeliveryOrigin::Ready,
                lock,
                session_id: record.session_id,
                dead_letter: record.dead_letter,
                envelope: record.envelope,
            })));
        }

        Ok(CommandOutcome::Received(None))
    }

    fn complete(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        lock_token: LockToken,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let held = self.held_lock(command, sequence, lock_token)?;
        self.stage_completed_delivery(command, sequence, &held, batch)?;
        Ok(CommandOutcome::Completed)
    }

    fn stage_completed_delivery(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        held: &HeldDelivery,
        batch: &mut WriteBatch,
    ) -> Result<(), BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        self.fence_retired_target(namespace, entity)?;

        batch.push_delete(keys::message(namespace, entity, sequence));
        batch.push_delete(keys::lock(namespace, entity, held.check_at, sequence));
        if let Some(expires_at) = held.record.expires_at {
            batch.push_delete(keys::expiry(namespace, entity, expires_at, sequence));
        }
        Ok(())
    }

    fn abandon(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        lock_token: LockToken,
        rewrite: ContentRewrite<'_>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let config = self.load_config(command)?;
        let HeldDelivery {
            mut record,
            check_at,
            origin,
            ..
        } = self.held_lock(command, sequence, lock_token)?;
        rewrite.apply(&config, &mut record)?;

        #[cfg(feature = "capacity-conservation-test-support")]
        self.prove_capacity_rewrite(&command.entity, &record)?;

        // Expiration is suspended while a receiver owns the lock. Once that
        // receiver gives it up, TTL takes precedence over redelivery.
        if record.is_expired_at(command.issued_at) {
            let dead_lettered =
                self.expire_message(command, &config, record, EXPIRED_DESCRIPTION, batch)?;
            return Ok(CommandOutcome::Abandoned { dead_lettered });
        }

        if exceeded_delivery_limit(command, &config, &record) {
            self.move_to_dead_letter(
                command,
                record,
                DeadLetterReason::MaxDeliveryCountExceeded,
                String::from("the message reached its maximum delivery count"),
                batch,
            )?;
            return Ok(CommandOutcome::Abandoned {
                dead_lettered: true,
            });
        }

        self.return_unsettled(command, record, check_at, origin, batch)?;
        Ok(CommandOutcome::Abandoned {
            dead_lettered: false,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn dead_letter(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        lock_token: LockToken,
        reason: &str,
        description: &str,
        rewrite: ContentRewrite<'_>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        if command.entity.is_dead_letter_queue() {
            return Err(BrokerError::DeadLetterQueueIsReserved);
        }
        let config = self.load_config(command)?;
        let HeldDelivery { mut record, .. } = self.held_lock(command, sequence, lock_token)?;
        rewrite.apply(&config, &mut record)?;
        #[cfg(feature = "capacity-conservation-test-support")]
        self.prove_capacity_rewrite(&command.entity, &record)?;
        self.move_to_dead_letter(
            command,
            record,
            DeadLetterReason::Application(reason.to_owned()),
            description.to_owned(),
            batch,
        )?;
        Ok(CommandOutcome::DeadLettered)
    }

    // ---- sessions ----------------------------------------------------------

    fn accept_session(
        &self,
        command: &Command,
        session_id: Option<&SessionId>,
        lock_duration_millis: Option<u64>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let config = self.load_config(command)?;
        if !config.requires_session {
            return Err(BrokerError::SessionNotSupported);
        }
        let lock_duration_millis = lock_duration_millis.unwrap_or(config.lock_duration_millis);
        let locked_until = command
            .issued_at
            .saturating_add_millis(lock_duration_millis);

        let Some(session_id) = session_id else {
            return self.accept_next_session(command, locked_until, batch);
        };

        // A named session can be accepted even when it holds nothing, which is
        // how a receiver waits on a session it knows is coming.
        let record = self.load_session(command, session_id)?;
        if record.live_lock_at(command.issued_at).is_some() {
            return Err(BrokerError::SessionAlreadyLocked {
                session_id: session_id.clone(),
            });
        }
        let accepted = self.lock_session(command, session_id, record, locked_until, batch)?;
        Ok(CommandOutcome::SessionAccepted(Some(accepted)))
    }

    /// Walks the entity's ready messages grouped by session, taking the first
    /// session nobody holds.
    fn accept_next_session(
        &self,
        command: &Command,
        locked_until: Timestamp,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        let prefix = keys::entity_session_ready_prefix(namespace, entity);
        let mut start = prefix.clone();

        for _ in 0..MAX_SESSION_SCAN {
            let Some((key, value)) = self.store.scan_from(&prefix, &start, 1)?.into_iter().next()
            else {
                return Ok(CommandOutcome::SessionAccepted(None));
            };

            let session_id = SessionId::new(
                keys::session_id_after(&prefix, &key).ok_or(BrokerError::MalformedIndexKey)?,
            )?;
            let record = self.load_session(command, &session_id)?;
            if record.live_lock_at(command.issued_at).is_none() {
                if self.topic_accounting.is_some() {
                    let sequence =
                        keys::trailing_sequence(&key).ok_or(BrokerError::MalformedIndexKey)?;
                    self.selected_message(command, sequence, &key, &value)?;
                }
                let accepted =
                    self.lock_session(command, &session_id, record, locked_until, batch)?;
                return Ok(CommandOutcome::SessionAccepted(Some(accepted)));
            }

            // Held by someone else: resume past every message of this session
            // rather than reading them only to reject them again.
            start = keys::after_session_ready(namespace, entity, &session_id);
        }

        Ok(CommandOutcome::SessionAccepted(None))
    }

    fn lock_session(
        &self,
        command: &Command,
        session_id: &SessionId,
        mut record: SessionRecord,
        locked_until: Timestamp,
        batch: &mut WriteBatch,
    ) -> Result<AcceptedSession, BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        let mut counters = self.load_counters(command)?;
        let token = LockToken::new(counters.next_lock_token);
        counters.next_lock_token = counters
            .next_lock_token
            .checked_add(1)
            .ok_or(BrokerError::LockTokenExhausted)?;

        // An elapsed lock still owns an index entry, which the sweep may not
        // have reached yet.
        if let Some(previous) = record.lock {
            batch.push_delete(keys::session_lock(
                namespace,
                entity,
                previous.locked_until,
                session_id,
            ));
        }

        let lock = SessionLock {
            token,
            locked_until,
        };
        record.lock = Some(lock);
        batch.push_put(
            keys::session(namespace, entity, session_id),
            codec::encode(&record)?,
        );
        batch.push_put(
            keys::session_lock(namespace, entity, locked_until, session_id),
            Vec::new(),
        );
        batch.push_put(
            keys::queue_counters(namespace, entity),
            codec::encode(&counters)?,
        );

        Ok(AcceptedSession {
            session_id: session_id.clone(),
            lock,
            state: record.state,
        })
    }

    fn release_session(
        &self,
        command: &Command,
        session: &SessionHold,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let (record, _) = self.held_session(command, session)?;
        self.clear_session_lock(command, &session.session_id, record, batch)?;
        Ok(CommandOutcome::SessionReleased)
    }

    fn renew_session_lock(
        &self,
        command: &Command,
        session: &SessionHold,
        lock_duration_millis: Option<u64>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let config = self.load_config(command)?;
        let (mut record, previous) = self.held_session(command, session)?;
        let namespace = &command.namespace;
        let entity = &command.entity;

        let locked_until = command
            .issued_at
            .saturating_add_millis(lock_duration_millis.unwrap_or(config.lock_duration_millis));

        // The token is unchanged, so a receiver mid-renewal keeps working.
        record.lock = Some(SessionLock {
            token: previous.token,
            locked_until,
        });
        batch.push_delete(keys::session_lock(
            namespace,
            entity,
            previous.locked_until,
            &session.session_id,
        ));
        batch.push_put(
            keys::session_lock(namespace, entity, locked_until, &session.session_id),
            Vec::new(),
        );
        batch.push_put(
            keys::session(namespace, entity, &session.session_id),
            codec::encode(&record)?,
        );
        Ok(CommandOutcome::SessionLockRenewed { locked_until })
    }

    fn renew_lock(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        lock_token: LockToken,
        lock_duration_millis: Option<u64>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let config = self.load_config(command)?;
        let HeldDelivery {
            mut record,
            check_at,
            origin,
            session_deadline,
        } = self.held_lock(command, sequence, lock_token)?;
        if let Some(locked_until) = session_deadline {
            // A message renewal cannot extend the grant or create a second
            // lease. Report the authoritative deadline to legacy callers.
            return Ok(CommandOutcome::LockRenewed {
                locked_until,
                lock_duration_millis: locked_until.as_millis() - command.issued_at.as_millis(),
            });
        }
        let lock_duration_millis = lock_duration_millis.unwrap_or(config.lock_duration_millis);
        let locked_until = command
            .issued_at
            .saturating_add_millis(lock_duration_millis);

        record.state = MessageState::Locked {
            token: lock_token,
            locked_until,
            origin,
        };
        batch.push_delete(keys::lock(
            &command.namespace,
            &command.entity,
            check_at,
            sequence,
        ));
        batch.push_put(
            keys::lock(&command.namespace, &command.entity, locked_until, sequence),
            Vec::new(),
        );
        batch.push_put(
            keys::message(&command.namespace, &command.entity, sequence),
            codec::message::encode(&record)?,
        );
        Ok(CommandOutcome::LockRenewed {
            locked_until,
            lock_duration_millis,
        })
    }

    fn set_session_state(
        &self,
        command: &Command,
        session: &SessionHold,
        state: &[u8],
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let (mut record, _) = self.held_session(command, session)?;
        record.state = state.to_vec();
        batch.push_put(
            keys::session(&command.namespace, &command.entity, &session.session_id),
            codec::encode(&record)?,
        );
        Ok(CommandOutcome::SessionStateSet)
    }

    fn get_session_state(
        &self,
        command: &Command,
        session: &SessionHold,
    ) -> Result<CommandOutcome, BrokerError> {
        let (record, _) = self.held_session(command, session)?;
        Ok(CommandOutcome::SessionState(record.state))
    }

    fn expire_session_locks(
        &self,
        command: &Command,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        self.fence_retired_target(namespace, entity)?;
        let prefix = keys::session_lock_prefix(namespace, entity);
        let locks = self.store.scan_prefix(&prefix, TIMER_SCAN_LIMIT)?;

        let mut released = 0;
        for (key, _) in locks {
            let (locked_until, session_id) =
                keys::session_lock_parts(&prefix, &key).ok_or(BrokerError::MalformedIndexKey)?;
            // Ordered by deadline, so the first lock still held ends the sweep.
            if locked_until > command.issued_at {
                break;
            }

            let session_id = SessionId::new(session_id)?;
            let record = self.load_session(command, &session_id)?;
            self.clear_session_lock(command, &session_id, record, batch)?;
            released += 1;
        }

        Ok(CommandOutcome::SessionLocksExpired { released })
    }

    /// Drops a session's lock while keeping its state, which outlives any one
    /// receiver. Settlement immediately loses authority; the message lock
    /// timer reaps remaining deliveries at their indexed checks.
    fn clear_session_lock(
        &self,
        command: &Command,
        session_id: &SessionId,
        mut record: SessionRecord,
        batch: &mut WriteBatch,
    ) -> Result<(), BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        if let Some(lock) = record.lock.take() {
            batch.push_delete(keys::session_lock(
                namespace,
                entity,
                lock.locked_until,
                session_id,
            ));
        }
        batch.push_put(
            keys::session(namespace, entity, session_id),
            codec::encode(&record)?,
        );
        Ok(())
    }

    /// Resolves a command's session hold, rejecting a token that does not match
    /// a lock that is still live.
    fn held_session(
        &self,
        command: &Command,
        session: &SessionHold,
    ) -> Result<(SessionRecord, SessionLock), BrokerError> {
        let record = self.load_session(command, &session.session_id)?;
        let lock = record.lock.ok_or_else(|| BrokerError::SessionLockNotHeld {
            session_id: session.session_id.clone(),
        })?;
        if lock.token != session.token {
            return Err(BrokerError::SessionLockNotHeld {
                session_id: session.session_id.clone(),
            });
        }
        if lock.locked_until <= command.issued_at {
            return Err(BrokerError::SessionLockExpired {
                session_id: session.session_id.clone(),
                locked_until: lock.locked_until,
            });
        }
        self.fence_retired_target(&command.namespace, &command.entity)?;
        Ok((record, lock))
    }

    fn receiving_session_lock(
        &self,
        command: &Command,
        session: Option<&SessionHold>,
    ) -> Result<Option<SessionLock>, BrokerError> {
        let Some(hold) = session else {
            return Ok(None);
        };
        let (_, lock) = self.held_session(command, hold)?;
        Ok(matches!(command.kind, CommandKind::ReceiveUnderSessionLock { .. }).then_some(lock))
    }

    fn take_delivery_lock(
        command: &Command,
        record: &mut MessageRecord,
        token: LockToken,
        lock_duration_millis: u64,
        origin: DeliveryOrigin,
        session_lock: Option<SessionLock>,
    ) -> DeliveryLock {
        if let Some(grant) = session_lock {
            record.state = MessageState::SessionLocked {
                token,
                check_at: grant.locked_until,
                origin,
                session_token: grant.token,
            };
            return DeliveryLock {
                token,
                locked_until: grant.locked_until,
                lock_duration_millis: grant.locked_until.as_millis()
                    - command.issued_at.as_millis(),
            };
        }
        let locked_until = command
            .issued_at
            .saturating_add_millis(lock_duration_millis);
        record.state = MessageState::Locked {
            token,
            locked_until,
            origin,
        };
        DeliveryLock {
            token,
            locked_until,
            lock_duration_millis,
        }
    }

    // ---- shared transitions ------------------------------------------------

    /// Resolves a settlement command to the message it names, rejecting a
    /// token that does not match the live lock.
    fn held_lock(
        &self,
        command: &Command,
        sequence: SequenceNumber,
        lock_token: LockToken,
    ) -> Result<HeldDelivery, BrokerError> {
        let session = if let CommandKind::SessionDelivery(delivery) = &command.kind {
            require_session_agreement(&self.load_config(command)?, true)?;
            let (_, grant) = self.held_session(command, delivery.hold())?;
            Some((delivery.hold(), grant))
        } else {
            None
        };
        let record = self.load_message(command, sequence)?;
        match record.state {
            MessageState::Locked {
                token,
                locked_until,
                origin,
            } => {
                if token != lock_token {
                    return Err(BrokerError::LockTokenMismatch { sequence });
                }
                if locked_until <= command.issued_at {
                    return Err(BrokerError::LockExpired {
                        sequence,
                        locked_until,
                    });
                }
                if let Some((hold, _)) = session
                    && record.session_id.as_ref() != Some(&hold.session_id)
                {
                    return Err(BrokerError::SessionLockNotHeld {
                        session_id: hold.session_id.clone(),
                    });
                }
                Ok(HeldDelivery {
                    record,
                    check_at: locked_until,
                    origin,
                    session_deadline: None,
                })
            }
            MessageState::SessionLocked {
                token,
                check_at,
                origin,
                session_token,
            } => {
                let (hold, grant) = session.ok_or(BrokerError::SessionRequired)?;
                if record.session_id.as_ref() != Some(&hold.session_id)
                    || session_token != hold.token
                {
                    return Err(BrokerError::SessionLockNotHeld {
                        session_id: hold.session_id.clone(),
                    });
                }
                if token != lock_token {
                    return Err(BrokerError::LockTokenMismatch { sequence });
                }
                // `held_session` checked the actual deadline, not the index's
                // earlier check. Return the latter so settlement removes it.
                Ok(HeldDelivery {
                    record,
                    check_at,
                    origin,
                    session_deadline: Some(grant.locked_until),
                })
            }
            _ => Err(BrokerError::MessageNotLocked { sequence }),
        }
    }

    /// Moves a message out of the active keyspace and into the dead-letter
    /// keyspace, clearing whichever index currently references it.
    fn move_to_dead_letter(
        &self,
        command: &Command,
        mut record: MessageRecord,
        reason: DeadLetterReason,
        description: String,
        batch: &mut WriteBatch,
    ) -> Result<(), BrokerError> {
        self.remove_message(command, &record, batch)?;
        let namespace = &command.namespace;
        let entity = &command.entity;
        let sequence = record.sequence;

        // Into the shadow queue as an ordinary ready message under its original
        // sequence — the same receive and settlement machinery drains it.
        // Lifetime and session are stripped: time to live does not apply in a
        // dead-letter queue, and its receivers hold no session.
        let dead_letter_queue = entity.dead_letter_queue()?;
        record.state = MessageState::Ready;
        record.expires_at = None;
        record.session_id = None;
        record.dead_letter = Some(DeadLetterInfo {
            reason,
            description,
            dead_lettered_at: command.issued_at,
        });
        #[cfg(feature = "capacity-conservation-test-support")]
        if matches!(
            record.dead_letter.as_ref().map(|info| &info.reason),
            Some(DeadLetterReason::Application(_))
        ) {
            self.prove_capacity_rewrite(&dead_letter_queue, &record)?;
        }
        batch.push_put(
            keys::message(namespace, &dead_letter_queue, sequence),
            codec::message::encode(&record)?,
        );
        batch.push_put(
            keys::ready(namespace, &dead_letter_queue, sequence),
            Vec::new(),
        );
        Ok(())
    }

    /// Applies the entity's `dead_lettering_on_message_expiration` policy to a
    /// message whose time to live has elapsed, and reports whether a
    /// dead-letter copy was staged. When disabled the message is deleted with
    /// every index entry its state owns, exactly as dead-lettering would
    /// remove it from the source, and nothing is written to the shadow.
    fn expire_message(
        &self,
        command: &Command,
        config: &QueueConfig,
        record: MessageRecord,
        description: &str,
        batch: &mut WriteBatch,
    ) -> Result<bool, BrokerError> {
        if config.dead_lettering_on_message_expiration {
            self.move_to_dead_letter(
                command,
                record,
                DeadLetterReason::TimeToLiveExpired,
                description.to_owned(),
                batch,
            )?;
            Ok(true)
        } else {
            self.remove_message(command, &record, batch)?;
            Ok(false)
        }
    }

    /// Deletes a message and the state and expiry index entries it owns.
    fn remove_message(
        &self,
        command: &Command,
        record: &MessageRecord,
        batch: &mut WriteBatch,
    ) -> Result<(), BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        let sequence = record.sequence;

        match record.state {
            MessageState::Ready => {
                batch.push_delete(self.ready_key(command, record));
            }
            MessageState::Deferred => {
                batch.push_delete(keys::deferred(namespace, entity, sequence));
            }
            MessageState::Locked { locked_until, .. }
            | MessageState::SessionLocked {
                check_at: locked_until,
                ..
            } => {
                batch.push_delete(keys::lock(namespace, entity, locked_until, sequence));
            }
            MessageState::Scheduled => {
                let enqueue_at = record
                    .scheduled_enqueue_at
                    .ok_or(BrokerError::ScheduledEnqueueTimeMissing { sequence })?;
                batch.push_delete(keys::scheduled(namespace, entity, enqueue_at, sequence));
            }
        }
        batch.push_delete(keys::message(namespace, entity, sequence));
        if let Some(expires_at) = record.expires_at {
            batch.push_delete(keys::expiry(namespace, entity, expires_at, sequence));
        }
        Ok(())
    }
}

const EXPIRED_DESCRIPTION: &str = "the message exceeded its time to live";

/// Whether abandoning or lock expiry should dead-letter rather than return the
/// message.
///
/// Never true inside a dead-letter queue: its shadow config carries an
/// unreachable delivery limit, and this guard keeps even a saturated delivery
/// count from cascading a message into a shadow of a shadow.
fn exceeded_delivery_limit(
    command: &Command,
    config: &QueueConfig,
    record: &MessageRecord,
) -> bool {
    !command.entity.is_dead_letter_queue() && record.delivery_count >= config.max_delivery_count
}

/// Rejects a command whose session argument disagrees with the queue.
///
/// A session identifier on a queue that does not use sessions is refused rather
/// than ignored: accepting it would promise an ordering the queue cannot keep.
fn require_session_agreement(config: &QueueConfig, names_session: bool) -> Result<(), BrokerError> {
    match (config.requires_session, names_session) {
        (true, false) => Err(BrokerError::SessionRequired),
        (false, true) => Err(BrokerError::SessionNotSupported),
        _ => Ok(()),
    }
}
