//! Broker identifiers, commands, state-machine rules, and errors.
//!
//! This crate holds the deterministic core of Switchyard. It knows nothing
//! about networking, consensus, or the AMQP wire format: it turns a replicated
//! [`Command`] into an atomic batch of storage mutations. Consensus decides the
//! order commands are applied in; this crate decides what each one means.

#![forbid(unsafe_code)]

#[cfg(feature = "capacity-conservation-test-support")]
pub mod capacity_conservation;
pub mod capacity_fence;
pub mod codec;
pub mod keys;
pub mod legacy_content;
pub mod snapshot_validation;

// Retained-byte kernel (#341); independent of live admission and SQL budgets.
pub mod retained_accounting;

pub mod admission;
mod command;
mod content;
mod durable_proposal;
mod entity_binding;
mod error;
mod identifier;
#[cfg(any(test, feature = "protected-index-fixture"))]
pub mod index_encoding;
#[cfg(all(
    feature = "namespace-catalog-fixture",
    not(any(test, feature = "protected-index-fixture"))
))]
pub mod index_encoding {
    pub mod namespace;
}
mod indexed;
#[cfg(feature = "local-primary-replies")]
mod local_primary_reply;
mod machine;
mod message;
mod queue;
mod rule;
mod session;
mod sql_filter;
mod time;
mod topic;
pub mod topic_accounting;

pub use codec::CodecError;
pub use command::{
    Command, CommandKind, CommandOutcome, MessageContent, MessageInput, RawMessage,
    SessionDelivery, TransactionOperationOutcome,
};
pub use content::{CONTENT_LIMITS, MessageContentError, PROPERTY_PATCH_HEADROOM_BYTES};
pub use durable_proposal::{
    DurableProposal, DurableProposalAuthority, DurableProposalError,
    FORWARDING_DELIVERY_PROPOSAL_VERSION, FORWARDING_OUTBOX_PROPOSAL_VERSION,
    ForwardingDeliveryProposal, ForwardingOutboxProposal, IndexedRetirementProposal, LeaseProposal,
    MAX_ACTOR_EVIDENCE_BYTES, MAX_DURABLE_PROPOSAL_BYTES, MAX_NAMESPACE_POLICY_PAYLOAD_BYTES,
    MAX_TRANSACTION_PROPOSAL_BYTES, ManagedProposal, ManagedProposalKind, ReplicatedProposal,
    TRANSACTION_PROPOSAL_VERSION, TransactionProposal, is_maintenance_command,
};
pub use entity_binding::{BoundCommand, EntityBinding, EntityBindingKind};
pub use error::{BrokerError, ForwardingCompletionRejectionKind};
pub use identifier::{
    DEAD_LETTER_QUEUE_SUFFIX, EntityPath, IdentifierError, MAX_ENTITY_PATH_BYTES,
    MAX_NAMESPACE_NAME_BYTES, MAX_PLACEMENT_GROUP_ID_BYTES, MAX_RULE_NAME_CHARACTERS,
    MAX_SESSION_ID_BYTES, MAX_SUBSCRIPTION_NAME_CHARACTERS, NamespaceName, PlacementGroupId,
    RuleName, SessionId, SubscriptionName,
};
pub use indexed::{
    IndexedApplyError, IndexedApplyOutcome, IndexedWriter, ManagedApplyOutcome, ManagedCommandGate,
    ManagedPolicyWrite,
};
pub use machine::forwarding::delivery::{
    ForwardingDestinationOperation, ForwardingDestinationQuota,
};
pub use machine::forwarding::outbox::{
    ForwardingOutboxEntry, ForwardingOutboxLedger, ForwardingOutboxOperation,
    ForwardingOutboxPayload, ForwardingSourceMutation, MAX_FORWARDING_OUTBOX_PAGE,
    MAX_FORWARDING_OUTBOX_PAYLOAD_BYTES,
};
pub use machine::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogError, AdminCatalogKind, AdminCatalogPage,
    AdminQueue, AdminSubscription, AdminTopic, DestinationAcknowledgement, DestinationChargeRule,
    DestinationCommitEffect, DestinationCommitProof, DestinationDeliveryOutcome,
    DestinationDeliveryStatus, DestinationQuotaCharge, DestinationQuotaOwnership,
    DestinationRetryableRefusal, DestinationTerminalRefusal, DuplicateDeliveryQuotaRule,
    ForwardingAtomicityRequirement, ForwardingCompletionError, ForwardingDeliveryGuarantee,
    ForwardingDestinationRole, ForwardingOperationId, ForwardingPlacementError, ForwardingPlan,
    ForwardingQuotaAccount, ForwardingQuotaError, ForwardingQuotaOwner, ForwardingQuotaOwnership,
    ForwardingRequest, ForwardingSide, ForwardingSourceRole, ForwardingTopology,
    GroupTransactionBuildError, GroupTransactionError, GroupTransactionLimits,
    GroupTransactionUsage, IndexedTransactionOperation, InheritedShadowPlacement,
    InheritedSubscriptionTarget, MAX_ADMIN_CATALOG_PAGE, MAX_ADMIN_CATALOG_SCAN,
    MAX_DEFERRED_RECEIVE_BATCH, MAX_FORWARDING_HOPS, MAX_GROUP_TRANSACTION_AMQP_BYTES,
    MAX_GROUP_TRANSACTION_FANOUT_COPIES, MAX_GROUP_TRANSACTION_FILTER_WORK,
    MAX_GROUP_TRANSACTION_KEY_VISITS, MAX_GROUP_TRANSACTION_MUTATION_BYTES,
    MAX_GROUP_TRANSACTION_MUTATIONS, MAX_GROUP_TRANSACTION_OPERATIONS,
    MAX_GROUP_TRANSACTION_READ_BYTES, MAX_GROUP_TRANSACTION_REPLY_BYTES,
    MAX_GROUP_TRANSACTION_RULE_BYTES, MAX_GROUP_TRANSACTION_RULE_ROWS,
    MAX_GROUP_TRANSACTION_TARGETS, MAX_GROUP_TRANSACTION_TOPIC_MEMBERS, MAX_PEEK_BATCH,
    MAX_PEEK_SCAN, MAX_RETIREMENT_KEYS, MAX_TRANSACTION_OPERATIONS, MAX_TRANSACTION_SEND_BYTES,
    PlacementBoundAuthority, PlacementGroupTransaction, PlacementTransactionOperation,
    QueueTransaction, ResolvedForwardingDestination, ResolvedForwardingSource, ResolvedQueueTarget,
    ResolvedSubscriptionTarget, ResolvedTopicTarget, ResolvedTransactionTarget, RetirementCursor,
    SourceCompletionDecision, SourceOutboxChargeRule, SourceOutboxReleaseRule,
    SourceQuotaOwnership, StateMachine, TIMER_SCAN_LIMIT, TransactionBudgetKind, TransactionError,
    TransactionOperation, TransactionPlacement, TransactionPlacementError, TransactionTargetRole,
    VerifiedSourceCompletion, check_forwarding_hop_count, parse_canonical_subscription_path,
    plan_cross_placement_forwarding, reject_forwarding_in_atomic_transaction_amqp,
    require_same_placement_atomic_scope, validate_transaction_amqp_bytes,
};
pub use message::{
    DeadLetterInfo, DeadLetterReason, Delivery, DeliveryGuarantee, DeliveryLock, DeliveryOrigin,
    LockToken, MAX_MESSAGE_ID_CHARACTERS, MessageEnvelope, MessageRecord, MessageRecordFormat,
    MessageState, OverlayProperty, ReceiveMode, SequenceNumber,
};
pub use queue::{
    DEFAULT_DUPLICATE_DETECTION_HISTORY_MILLIS, DEFAULT_LOCK_DURATION_MILLIS,
    DEFAULT_MAX_DELIVERY_COUNT, DEFAULT_MAX_MESSAGE_BYTES, MAX_DUPLICATE_DETECTION_HISTORY_MILLIS,
    MAX_LOCK_DURATION_MILLIS, MAX_QUEUE_CAPACITY_BYTES, MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
    QUEUE_CAPACITY_GRANULARITY_BYTES, QueueCapacity, QueueConfig, QueueConfigError,
    QueueConfigUpdate, QueueCounters, QueueTimeToLiveUpdate,
};
pub use rule::{
    CorrelationFilter, CorrelationValue, DEFAULT_RULE_NAME, FILTER_EVALUATION_DEAD_LETTER_REASON,
    FilterProperties, MAX_CORRELATION_FILTER_BYTES, MAX_CORRELATION_VALUE_BYTES, MAX_RULE_PAGE,
    MAX_SQL_ACTION_PATCH_BYTES, MAX_SQL_ACTION_PATCH_PROPERTIES, MAX_SQL_ACTION_STATEMENTS,
    MAX_SUBSCRIPTION_RULES, MAX_TOPIC_SQL_RULES, RuleConfigError, RuleDefinition, RuleFilter,
    SqlActionCompileError, SqlActionError, SqlActionLimits, SqlActionMetrics, SqlActionPatch,
    SqlActionProgram, SqlActionProperty, SqlRuleAction, SqlRuleFilter,
};
pub use session::{AcceptedSession, SessionHold, SessionLock, SessionRecord};
pub use sql_filter::{
    MAX_SQL_COMPARISON_BYTES, MAX_SQL_COMPILE_NODES, MAX_SQL_COMPILE_SOURCE_BYTES,
    MAX_SQL_COMPILE_TOKENS, MAX_SQL_EVALUATION_WORK, MAX_SQL_EXPRESSION_BYTES,
    MAX_SQL_EXPRESSION_DEPTH, MAX_SQL_EXPRESSION_NODES, MAX_SQL_EXPRESSION_TOKENS,
    MAX_SQL_EXPRESSION_UTF16_UNITS, MAX_SQL_IN_OPERANDS, MAX_SQL_LIKE_PATTERN_BYTES,
    MAX_SQL_PARSER_DEPTH, MAX_SQL_REGEX_BYTES, SqlCompileBudget, SqlCompileError, SqlCompileLimit,
    SqlCompileUsage, SqlEvaluationBudget, SqlEvaluationError, SqlEvaluationLimit,
    SqlEvaluationUsage, SqlMessageContext, SqlProgram, SqlProgramMetrics, SqlProperty,
    SqlSystemProperty, SqlSystemValue, SqlTruth, SqlValue,
};
pub use time::Timestamp;
pub use topic::{
    MAX_TOPIC_SUBSCRIPTIONS, SubscriptionConfig, SubscriptionConfigError, SubscriptionConfigUpdate,
    TopicCapacity, TopicConfig, TopicConfigError, TopicConfigUpdate,
};
