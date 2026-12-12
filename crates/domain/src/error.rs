use storage::StorageError;
use thiserror::Error;

use crate::{
    CodecError, EntityPath, IdentifierError, MessageContentError, QueueConfigError,
    RuleConfigError, RuleName, SequenceNumber, SessionId, SubscriptionConfigError, Timestamp,
    TopicConfigError, TransactionBudgetKind,
};

/// Specific deterministic refusal reason when a destination delivery outcome
/// cannot retire a pending forwarding source outbox obligation (#514).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ForwardingCompletionRejectionKind {
    MissingAcknowledgement,
    AmbiguousOutcome,
    RetryableRefusal,
    TerminalRefusalRequiresDisposition,
    OperationIdMismatch,
    DestinationAuthorityMismatch,
    InvalidCommitProof,
    EffectKindMismatch,
    InconsistentQuotaCharge,
    StaleDestinationTerm,
}

/// Every rejection the state machine can produce.
///
/// These are decided from replicated state alone, so a follower replaying a
/// command rejects it exactly where the leader did.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum BrokerError {
    #[error("capacity reservation model 1 does not support message version {version}")]
    CapacityMessageUnsupported { version: u8 },
    #[error("retained commitment {committed} exceeds the owner limit {limit}")]
    RetainedCapacityExceeded { committed: u64, limit: u64 },
    #[error("capacity test owner must be dropped and reopened after an ambiguous write")]
    CapacityWriterUnusable,
    #[error("capacity-owned state requires unsupported lifecycle conservation")]
    CapacityStateUnsupported,
    #[error("capacity-owned state is corrupt or has incompatible ownership")]
    CapacityStateCorrupt,
    #[error("retained-capacity accounting overflowed or underflowed")]
    CapacityArithmeticCorrupt,
    #[error("capacity-owned queue has no usage row; implicit rebuild is forbidden")]
    CapacityUsageMissing,
    #[error("entity does not exist")]
    EntityNotFound,
    #[error("retained entity authority no longer names the live owner")]
    StaleEntityBinding,
    #[error("command scope does not match its retained entity authority")]
    InvalidEntityBinding,
    #[error("queue does not exist")]
    QueueNotFound,
    #[error("queue already exists")]
    QueueAlreadyExists,
    #[error("topic does not exist")]
    TopicNotFound,
    #[error("topic already exists")]
    TopicAlreadyExists,
    #[error("an entity of another kind already exists at this path")]
    EntityAlreadyExists,
    #[error("the entity path uses a reserved Service Bus suffix")]
    EntityPathReserved,
    #[error("subscription already exists")]
    SubscriptionAlreadyExists,
    #[error("subscription does not exist")]
    SubscriptionNotFound,
    #[error("rule {name} already exists")]
    RuleAlreadyExists { name: RuleName },
    #[error("rule {name} does not exist")]
    RuleNotFound { name: RuleName },
    #[error("a subscription cannot have more than {maximum} rules")]
    RuleLimitExceeded { maximum: usize },
    #[error("a topic cannot have more than {maximum} SQL rules across its subscriptions")]
    SqlRuleLimitExceeded { maximum: usize },
    #[error("a rule listing must request at least one rule")]
    EmptyRulePage,
    #[error("a rule listing requested {requested} rules, exceeding the page limit of {maximum}")]
    RulePageTooLarge { requested: u32, maximum: u32 },
    #[error("a topic cannot have more than {maximum} subscriptions")]
    SubscriptionLimitExceeded { maximum: usize },
    #[error("topic subscription index references missing queue {entity}")]
    DanglingSubscription { entity: EntityPath },
    #[error("topic ownership metadata is corrupt")]
    TopicTopologyCorrupt,
    #[error("entity ownership metadata is corrupt")]
    EntityMetadataCorrupt,
    #[error("messages cannot be sent directly to a topic subscription")]
    SubscriptionSendNotAllowed,
    #[error("messages cannot be received directly from a topic")]
    TopicReceiveNotSupported,
    #[error("session-bearing topic messages are not supported yet")]
    TopicSessionNotSupported,
    #[error("message {sequence} does not exist")]
    MessageNotFound { sequence: SequenceNumber },
    #[error("message {sequence} is not locked")]
    MessageNotLocked { sequence: SequenceNumber },
    #[error("lock token does not match the lock held on message {sequence}")]
    LockTokenMismatch { sequence: SequenceNumber },
    #[error("the lock on message {sequence} expired at {locked_until}")]
    LockExpired {
        sequence: SequenceNumber,
        locked_until: Timestamp,
    },
    #[error("message body of {body_bytes} bytes exceeds the queue limit of {maximum_bytes}")]
    MessageTooLarge {
        body_bytes: usize,
        maximum_bytes: usize,
    },
    #[error(
        "message identifier has {characters} characters, exceeding the {maximum}-character limit"
    )]
    MessageIdTooLong { characters: usize, maximum: usize },
    #[error("a message batch must contain at least one message")]
    EmptyMessageBatch,
    #[error("sequence number space exhausted")]
    SequenceNumberExhausted,
    #[error("lock token space exhausted")]
    LockTokenExhausted,
    #[error("every message in a batch sent to a session queue must use the same session")]
    MessageBatchSessionMismatch,
    #[error("peek must request at least one message")]
    EmptyPeek,
    #[error("a deferred receive must name at least one sequence number")]
    EmptyDeferredReceive,
    #[error(
        "deferred receive named {count} sequence numbers, exceeding the batch limit of {maximum}"
    )]
    DeferredReceiveBatchTooLarge { count: usize, maximum: usize },
    #[error("deferred receive named message {sequence} more than once")]
    DuplicateDeferredSequence { sequence: SequenceNumber },
    #[error("message {sequence} is not deferred")]
    MessageNotDeferred { sequence: SequenceNumber },
    #[error("scheduled cancellation must name at least one sequence number")]
    EmptyScheduledCancellation,
    #[error("scheduled cancellation named message {sequence} more than once")]
    DuplicateScheduledSequence { sequence: SequenceNumber },
    #[error("message {sequence} is not scheduled")]
    MessageNotScheduled { sequence: SequenceNumber },
    #[error("scheduled message {sequence} has no scheduled enqueue timestamp")]
    ScheduledEnqueueTimeMissing { sequence: SequenceNumber },
    #[error("deferred message {sequence} belongs to another session")]
    DeferredMessageSessionMismatch { sequence: SequenceNumber },
    #[error("command timestamp {proposed} precedes the applied timestamp {last_applied}")]
    ClockRegression {
        last_applied: Timestamp,
        proposed: Timestamp,
    },
    #[error("invalid queue configuration: {0}")]
    QueueConfig(#[from] QueueConfigError),
    #[error("invalid topic configuration: {0}")]
    TopicConfig(#[from] TopicConfigError),
    #[error("invalid subscription configuration: {0}")]
    SubscriptionConfig(#[from] SubscriptionConfigError),
    #[error("invalid rule configuration: {0}")]
    RuleConfig(#[from] RuleConfigError),
    #[error("invalid message content: {0}")]
    MessageContent(#[from] MessageContentError),
    #[error("a dead-letter queue exists only as the shadow of its parent")]
    DeadLetterQueueIsReserved,
    #[error("queue requires a session and the command named none")]
    SessionRequired,
    #[error("queue does not use sessions")]
    SessionNotSupported,
    #[error("session {session_id} is held by another receiver")]
    SessionAlreadyLocked { session_id: SessionId },
    #[error("no live lock on session {session_id} matches the token presented")]
    SessionLockNotHeld { session_id: SessionId },
    #[error("the lock on session {session_id} expired at {locked_until}")]
    SessionLockExpired {
        session_id: SessionId,
        locked_until: Timestamp,
    },
    #[error("transaction target profile is outside the supported ordinary placement-group scope")]
    TransactionUnsupportedProfile,
    #[error(
        "transaction operation {index} requires immediate non-session AMQP content without forwarding"
    )]
    TransactionUnsupportedAmqp { index: usize },
    #[error("transaction exceeded deterministic {limit} ceiling")]
    TransactionBudgetExceeded { limit: TransactionBudgetKind },
    #[error("index entry references missing message {sequence}")]
    DanglingIndexEntry { sequence: SequenceNumber },
    #[error("index key is malformed")]
    MalformedIndexKey,
    #[error(
        "forwarding source outbox quota commitment {committed} exceeds the owner limit {limit}"
    )]
    ForwardingOutboxQuotaExceeded { committed: u64, limit: u64 },
    #[error(
        "forwarding source outbox quota limit {requested:?} conflicts with persisted owner limit {persisted:?}"
    )]
    ForwardingOutboxLimitConflict {
        persisted: Option<u64>,
        requested: Option<u64>,
    },
    #[error("forwarding hop count {hops} reached the maximum ceiling of {maximum} hops")]
    ForwardingHopLimitExceeded { hops: u8, maximum: u8 },
    #[error("forwarding outbox completion rejected: {kind:?}")]
    ForwardingCompletionRejected {
        kind: ForwardingCompletionRejectionKind,
    },
    #[error("forwarding outbox obligation {sequence} is not pending")]
    ForwardingObligationNotPending { sequence: SequenceNumber },
    #[error("forwarding source outbox persistence metadata is corrupt")]
    ForwardingOutboxCorrupt,
    #[error(transparent)]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    Codec(#[from] CodecError),
    /// An identifier read back out of an index key failed to validate, which
    /// means the key was not one this build wrote.
    #[error(transparent)]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    Identifier(#[from] IdentifierError),
    #[error(transparent)]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    Storage(#[from] StorageError),
    #[error("the destination owner has not authorized forwarding from this source placement")]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDestinationNotAuthorized,
    #[error("forwarding destination quota commitment {committed} exceeds the owner limit {limit}")]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDestinationQuotaExceeded { committed: u64, limit: u64 },
    #[error("forwarding operation conflicts with a previously committed destination receipt")]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDeliveryConflict,
    #[error("forwarding destination policy or receipt metadata is corrupt")]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDestinationCorrupt,
    #[error("destination term {term} is older than the outbox obligation requires ({minimum})")]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    ForwardingDestinationTerm { term: u64, minimum: u64 },
    #[error("namespace lease identity, expiry or authority conflict")]
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    NamespaceLeaseConflict,
    #[error("namespace placement rate exhausted ({limit} originals per {window_millis}ms)")]
    NamespaceRateExceeded { limit: u64, window_millis: u64 },
    #[error("namespace broker backlog is full ({limit} waiting requests)")]
    NamespaceBacklogFull { limit: u32 },
}
