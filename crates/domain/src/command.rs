use serde::{Deserialize, Serialize};

use crate::{
    AcceptedSession, Delivery, EntityPath, LockToken, MessageEnvelope, NamespaceName,
    OverlayProperty, QueueConfig, QueueConfigUpdate, ReceiveMode, RuleDefinition, RuleFilter,
    RuleName, SequenceNumber, SessionHold, SessionId, SubscriptionConfig, SubscriptionConfigUpdate,
    SubscriptionName, Timestamp, TopicConfig, TopicConfigUpdate,
};

/// One message supplied to an atomic broker operation.
///
/// This is the reusable form of the fields on [`CommandKind::Send`]. Keeping
/// it independent of the command lets protocol adapters build a collection
/// without changing the singular send contract.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct MessageInput {
    pub message_id: String,
    pub body: Vec<u8>,
    /// Overrides the queue default when set.
    pub time_to_live_millis: Option<u64>,
    /// Required on a queue that requires sessions, and refused on one that
    /// does not.
    pub session_id: Option<SessionId>,
    /// Keeps the message outside the ready and expiry indexes until this
    /// replicated timestamp is reached by the timer worker.
    pub scheduled_enqueue_at: Option<Timestamp>,
    /// Lossless protocol-native message bytes. The broker keeps these opaque
    /// while using the normalized fields above for its decisions.
    pub envelope: Option<MessageEnvelope>,
}

/// One message's original content, carried once by a content send.
///
/// The state machine derives every normalized field of AMQP content when it
/// applies the send. Legacy content produces V2 records; Azure-text content
/// produces V3 records. Content is
/// not validated when it is built or decoded from a durable proposal, so
/// invalid content survives replication and is refused deterministically.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageContent {
    /// One complete encoded AMQP message with frozen legacy ID projection.
    Amqp(Vec<u8>),
    /// Bytes from a producer without a protocol envelope.
    Raw(RawMessage),
    /// Original AMQP bytes with Azure SDK text IDs in the filter projection.
    /// Duplicate detection still uses the legacy identifier identity. Durable
    /// proposals containing this intent require V9, never V4.
    AmqpTextIds(Vec<u8>),
    /// V21 single queue transfer. Uses Azure text IDs and permits group-id
    /// as metadata on immediate sends to ordinary queues.
    AmqpQueueGroupId(Vec<u8>),
}

/// A message without a protocol envelope, with its normalized fields stated
/// explicitly because there is nothing to derive them from.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RawMessage {
    pub message_id: String,
    pub body: Vec<u8>,
    pub time_to_live_millis: Option<u64>,
    pub session_id: Option<SessionId>,
    pub scheduled_enqueue_at: Option<Timestamp>,
}

/// One replicated instruction for the broker state machine.
///
/// The leader stamps `issued_at` before proposing. Followers apply the same
/// value, which is what keeps lock deadlines and expiry decisions identical
/// across replicas.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Command {
    pub namespace: NamespaceName,
    pub entity: EntityPath,
    pub issued_at: Timestamp,
    pub kind: CommandKind,
}

impl Command {
    pub fn new(
        namespace: NamespaceName,
        entity: EntityPath,
        issued_at: Timestamp,
        kind: CommandKind,
    ) -> Self {
        Self {
            namespace,
            entity,
            issued_at,
            kind,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandKind {
    CreateQueue {
        config: QueueConfig,
    },
    CreateTopic {
        config: TopicConfig,
    },
    /// Creates one durable match-all subscription below `Command::entity`,
    /// which names its already-existing topic.
    CreateSubscription {
        name: SubscriptionName,
        config: SubscriptionConfig,
    },
    /// Creates one actionless rule below the subscription named by
    /// `Command::entity`. A SQL filter is compiled before anything is staged.
    CreateRule {
        name: RuleName,
        filter: RuleFilter,
    },
    DeleteRule {
        name: RuleName,
    },
    /// Lists rules in canonical-name order. `skip` is zero-based.
    ListRules {
        skip: u32,
        max_rules: u32,
    },
    Send {
        message_id: String,
        body: Vec<u8>,
        /// Overrides the queue default when set.
        time_to_live_millis: Option<u64>,
        /// Required on a queue that requires sessions, and refused on one that
        /// does not.
        session_id: Option<SessionId>,
        /// When set, persists a browseable scheduled placeholder instead of
        /// making the message immediately available to receivers.
        scheduled_enqueue_at: Option<Timestamp>,
        /// Lossless protocol-native message bytes. The broker keeps these
        /// opaque while using the normalized fields above for its decisions.
        envelope: Option<MessageEnvelope>,
    },
    /// Persists every message in one atomic storage commit.
    SendBatch {
        messages: Vec<MessageInput>,
    },
    /// Atomically removes scheduled placeholders. Every sequence must still
    /// name a scheduled message or the command writes nothing.
    CancelScheduled {
        sequences: Vec<SequenceNumber>,
    },
    /// Browses stored messages without acquiring a lock or changing their
    /// delivery state. `from_sequence` is inclusive; zero starts at the first
    /// available message.
    Peek {
        from_sequence: SequenceNumber,
        max_messages: u32,
        /// `None` browses every session on a session queue. A supplied hold
        /// must still be live and restricts the page to that session.
        session: Option<SessionHold>,
    },
    Receive {
        mode: ReceiveMode,
        /// Overrides the queue default when set.
        lock_duration_millis: Option<u64>,
        /// The session lock this receive draws from. Required on a queue that
        /// requires sessions, and refused on one that does not.
        session: Option<SessionHold>,
    },
    Complete {
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
    Abandon {
        sequence: SequenceNumber,
        lock_token: LockToken,
        /// An updated protocol envelope after applying properties-to-modify.
        /// `None` keeps the envelope that arrived with the send.
        replacement_envelope: Option<MessageEnvelope>,
    },
    /// Removes a locked message from ordinary delivery until a receiver asks
    /// for its sequence number explicitly.
    Defer {
        sequence: SequenceNumber,
        lock_token: LockToken,
        /// An updated protocol envelope after applying properties-to-modify.
        /// `None` keeps the envelope that arrived with the send.
        replacement_envelope: Option<MessageEnvelope>,
    },
    /// Atomically retrieves explicitly deferred messages in caller order.
    ReceiveDeferred {
        sequences: Vec<SequenceNumber>,
        mode: ReceiveMode,
        /// Overrides the queue default when set.
        lock_duration_millis: Option<u64>,
        /// Required on a queue that requires sessions. Every requested message
        /// must belong to the held session.
        session: Option<SessionHold>,
    },
    DeadLetter {
        sequence: SequenceNumber,
        lock_token: LockToken,
        reason: String,
        description: String,
        /// An updated protocol envelope after applying properties-to-modify.
        /// `None` keeps the envelope that arrived with the send.
        replacement_envelope: Option<MessageEnvelope>,
    },
    /// Extends a message lock without changing its token.
    RenewLock {
        sequence: SequenceNumber,
        lock_token: LockToken,
        /// Overrides the queue default when set.
        lock_duration_millis: Option<u64>,
    },
    /// Takes exclusive ownership of a session.
    AcceptSession {
        /// `None` accepts the next session that has a ready message and is not
        /// already held.
        session_id: Option<SessionId>,
        /// Overrides the queue default when set.
        lock_duration_millis: Option<u64>,
    },
    /// Gives up a session so another receiver can take it. Already locked
    /// messages still need their normal timer check to return for delivery.
    ReleaseSession {
        session: SessionHold,
    },
    /// Extends a session lock without changing its token.
    RenewSessionLock {
        session: SessionHold,
        /// Overrides the queue default when set.
        lock_duration_millis: Option<u64>,
    },
    /// Replaces the opaque state stored alongside a session.
    SetSessionState {
        session: SessionHold,
        state: Vec<u8>,
    },
    /// Reads the opaque state stored alongside a session.
    GetSessionState {
        session: SessionHold,
    },
    /// Proposed by the leader's timer worker. Returns messages whose lock has
    /// elapsed, or dead-letters them once they reach the delivery limit.
    ExpireLocks,
    /// Proposed by the leader's timer worker. Dead-letters messages whose time
    /// to live has elapsed.
    ExpireMessages,
    /// Proposed by the leader's timer worker. Releases sessions whose lock has
    /// elapsed.
    ExpireSessionLocks,
    /// Proposed by the leader's timer worker. Activates due placeholders with
    /// new sequence numbers, either making queue messages ready or atomically
    /// routing topic publications to their current matching subscriptions.
    ActivateScheduled,
    /// Proposed by the leader's timer worker. Removes message identifiers whose
    /// duplicate-detection history window elapsed.
    ExpireDuplicateHistory,
    /// Changes future queue admissions/locks without rewriting existing records.
    UpdateQueue {
        update: QueueConfigUpdate,
    },
    /// Updates the parent topic and propagates its size limit to listed children.
    UpdateTopic {
        update: TopicConfigUpdate,
    },
    /// Updates one subscription below the parent topic in `Command::entity`.
    UpdateSubscription {
        name: SubscriptionName,
        update: SubscriptionConfigUpdate,
    },
    /// [`CommandKind::Send`] from original content; durable as proposal V4.
    SendContent {
        content: MessageContent,
    },
    /// [`CommandKind::SendBatch`] from original content; durable as proposal
    /// V4. One invalid child refuses the whole batch.
    SendContentBatch {
        messages: Vec<MessageContent>,
    },
    /// [`CommandKind::Abandon`] with a sparse application-property patch over
    /// the stored copy instead of a replacement envelope; durable as proposal
    /// V4. An empty patch leaves the copy's content untouched.
    AbandonWithPatch {
        sequence: SequenceNumber,
        lock_token: LockToken,
        patch: Vec<OverlayProperty>,
    },
    /// [`CommandKind::Defer`] with a sparse property patch; durable as V4.
    DeferWithPatch {
        sequence: SequenceNumber,
        lock_token: LockToken,
        patch: Vec<OverlayProperty>,
    },
    /// [`CommandKind::DeadLetter`] with a sparse property patch; durable as V4.
    DeadLetterWithPatch {
        sequence: SequenceNumber,
        lock_token: LockToken,
        reason: String,
        description: String,
        patch: Vec<OverlayProperty>,
    },
    /// Domain-only rule action intent, fenced by durable proposal V10.
    CreateRuleWithAction {
        name: RuleName,
        filter: RuleFilter,
        action: crate::SqlRuleAction,
    },
    /// Hides the exact retained owner and creates its cleanup job. Requires
    /// primary-owner binding; a binding to the dead-letter endpoint is insufficient.
    BeginEntityRetirement,
    /// Removes a bounded page from an already hidden owner. The original
    /// generation must match the persisted job; this cannot retire a live owner.
    ContinueEntityRetirement {
        generation: u64,
    },
    /// Settlement or message-lock renewal under the grant that acquired the
    /// delivery. Persistence uses the private V13 proposal codec.
    #[serde(skip)]
    SessionDelivery(SessionDelivery),
    /// Topic-only publication under session-aware semantics. Historic sends
    /// still refuse SessionId on topics when replayed.
    #[serde(skip)]
    PublishSessionContent {
        messages: Vec<MessageContent>,
    },
    /// Peek-lock under the original session grant. A delivery created this
    /// way shares the session deadline rather than taking an independent lock.
    #[serde(skip)]
    ReceiveUnderSessionLock {
        session: SessionHold,
        /// `None` draws from ready messages. `Some` retrieves deferred
        /// messages by sequence.
        deferred_sequences: Option<Vec<SequenceNumber>>,
    },
}

/// A delivery operation and its original session grant. Only existing
/// settlement and message-renewal operations may be guarded this way.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionDelivery {
    hold: SessionHold,
    operation: Box<CommandKind>,
}

impl SessionDelivery {
    pub fn new(hold: SessionHold, operation: CommandKind) -> Option<Self> {
        if !matches!(
            operation,
            CommandKind::Complete { .. }
                | CommandKind::Abandon { .. }
                | CommandKind::AbandonWithPatch { .. }
                | CommandKind::Defer { .. }
                | CommandKind::DeferWithPatch { .. }
                | CommandKind::DeadLetter { .. }
                | CommandKind::DeadLetterWithPatch { .. }
                | CommandKind::RenewLock { .. }
        ) {
            return None;
        }
        Some(Self {
            hold,
            operation: Box::new(operation),
        })
    }

    pub fn hold(&self) -> &SessionHold {
        &self.hold
    }

    pub fn operation(&self) -> &CommandKind {
        &self.operation
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "local-primary-replies", derive(Serialize, Deserialize))]
pub enum CommandOutcome {
    QueueCreated,
    TopicCreated,
    SubscriptionCreated {
        entity: EntityPath,
    },
    RuleCreated,
    RuleDeleted,
    RulesListed {
        #[cfg_attr(
            feature = "local-primary-replies",
            serde(with = "crate::local_primary_reply::rules")
        )]
        rules: Vec<RuleDefinition>,
    },
    Sent {
        sequence: SequenceNumber,
    },
    /// The send was accepted but its message identifier was still present in
    /// the entity's duplicate-detection history.
    DuplicateSuppressed {
        sequence: SequenceNumber,
    },
    BatchSent {
        sequences: Vec<SequenceNumber>,
        /// Children that were actually persisted; every input still receives a
        /// deterministic sequence slot in `sequences`.
        stored: u32,
    },
    /// A topic publication committed atomically. Every sequence is owned by the
    /// topic and is either stamped into its immediate subscription copies or
    /// names a topic-owned scheduled placeholder. The returned subscriptions
    /// contain only paths populated immediately, followed by the dead-letter
    /// queues that received a filter-error copy; scheduled fanout reports its
    /// destinations from [`CommandOutcome::ScheduledActivated`].
    Published {
        sequences: Vec<SequenceNumber>,
        subscriptions: Vec<EntityPath>,
    },
    ScheduledCancelled {
        cancelled: u32,
    },
    ScheduledActivated {
        activated: u32,
        /// Concrete receive paths made ready by activation, with each path
        /// reported once. Queue activation names its queue; topic activation
        /// names only the subscriptions that received a matching copy, then
        /// the dead-letter queues that received a filter-error copy.
        deliverable_entities: Vec<EntityPath>,
    },
    DuplicateHistoryExpired {
        removed: u32,
    },
    Peeked(Vec<Delivery>),
    /// `None` when the queue held no deliverable message.
    Received(Option<Delivery>),
    Completed,
    /// `dead_lettered` is false both when the message returned to ready and
    /// when its elapsed lifetime deleted it under a disabled expiry policy.
    Abandoned {
        dead_lettered: bool,
    },
    Deferred,
    /// Live requested messages, in caller order. An expired deferred message
    /// is omitted after the entity's expiry policy dead-letters or deletes it.
    DeferredReceived(Vec<Delivery>),
    DeadLettered,
    LockRenewed {
        locked_until: Timestamp,
        /// Effective duration used to extend the lock, after applying any
        /// per-renewal override.
        lock_duration_millis: u64,
    },
    /// Every elapsed lock handled is counted exactly once. In-memory reply only;
    /// no outcome is persisted.
    LocksExpired {
        returned_to_ready: u32,
        dead_lettered: u32,
        /// Expired messages deleted under a disabled expiry policy.
        deleted: u32,
    },
    /// Every due expiry entry handled is counted exactly once.
    MessagesExpired {
        dead_lettered: u32,
        /// Expired messages deleted under a disabled expiry policy.
        deleted: u32,
        /// Due entries of locked, deferred or scheduled messages, removed from
        /// the expiry index while the message itself is kept.
        index_entries_retired: u32,
    },
    /// `None` when no session was available to accept.
    SessionAccepted(Option<AcceptedSession>),
    SessionReleased,
    SessionLockRenewed {
        locked_until: Timestamp,
    },
    SessionStateSet,
    SessionState(Vec<u8>),
    SessionLocksExpired {
        released: u32,
    },
    QueueUpdated,
    TopicUpdated,
    SubscriptionUpdated,
    /// One immutable placement-group transaction (V17) committed atomically.
    /// Carries compact per-operation results and bounded deduplicated concrete
    /// receive paths (queues, subscriptions, and internal filter/action-error
    /// dead-letter shadows) made deliverable by this commit.
    ///
    /// Placed before the `serde(skip)` retirement variants so binary serde
    /// formats (`postcard`) assign identical variant indices on serialize and
    /// deserialize.
    TransactionCommitted {
        outcomes: Vec<TransactionOperationOutcome>,
        deliverable_entities: Vec<EntityPath>,
    },
    /// Some due lock index entries were moved to their live session deadline.
    /// Count them toward the bounded timer page without reporting redelivery.
    ///
    /// Placed before the `serde(skip)` retirement variants for the same binary
    /// serde (`postcard`) variant-index reason as [`Self::TransactionCommitted`].
    LocksExpiredWithReschedules {
        returned_to_ready: u32,
        dead_lettered: u32,
        deleted: u32,
        rescheduled: u32,
    },
    /// One forwarding source operation committed atomically with its durable
    /// source outbox obligation and exact source owner quota charge (#514).
    ///
    /// Placed before the `serde(skip)` retirement variants for the same binary
    /// serde (`postcard`) variant-index reason as [`Self::TransactionCommitted`].
    ForwardingSourceCommitted {
        source_sequence: SequenceNumber,
        obligation_sequence: SequenceNumber,
        charged_bytes: u64,
        committed_bytes: u64,
        active_obligations: u64,
        hop_count: u8,
    },
    /// A forwarded send was suppressed by the source entity's duplicate
    /// detection history, leaving zero outbox obligation and zero outbox charge.
    ForwardingSourceDuplicateSuppressed {
        source_sequence: SequenceNumber,
    },
    /// One pending source outbox obligation was completed after verifying its
    /// matching destination acknowledgement, releasing only its recorded charge.
    ForwardingObligationCompleted {
        obligation_sequence: SequenceNumber,
        released_bytes: u64,
        remaining_committed_bytes: u64,
        remaining_obligations: u64,
        destination_status: crate::DestinationDeliveryStatus,
    },
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    EntityRetirementStarted {
        generation: u64,
    },
    /// A direct child retirement must finish before its topic can be retired.
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    EntityRetirementWaitingForSubscription {
        entity: EntityPath,
    },
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    EntityRetirementProgress {
        deleted: u32,
        complete: bool,
    },
    /// The destination owner updated its forwarding allowlist and byte limit.
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDestinationConfigured,
    /// Result of the destination-owner delivery, carrying the original effect's
    /// commit coordinates on both the first commit and a matching retry.
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDestinationCommitted {
        proof: crate::DestinationCommitProof,
        status: crate::DestinationDeliveryStatus,
        quota_charge: crate::DestinationQuotaCharge,
    },
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    NamespaceLeaseCommitted {
        live: u64,
    },
}

/// Compact per-operation outcome returned inside
/// [`CommandOutcome::TransactionCommitted`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum TransactionOperationOutcome {
    Sent { sequence: SequenceNumber },
    DuplicateSuppressed { sequence: SequenceNumber },
    Published { sequence: SequenceNumber },
    Completed,
}
