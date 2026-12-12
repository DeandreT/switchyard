//! The AMQP error condition a broker rejection is reported as.
//!
//! A client's SDK decides whether to retry, whether to re-acquire a lock, and
//! which exception to raise from the condition symbol alone. Mapping every
//! rejection deliberately is therefore part of behaving like Service Bus, not
//! cosmetic: reporting a lost lock as a generic internal error turns a routine
//! redelivery into an application failure.

use domain::BrokerError;

pub const NOT_FOUND: &str = "amqp:not-found";
pub const NOT_ALLOWED: &str = "amqp:not-allowed";
pub const INTERNAL_ERROR: &str = "amqp:internal-error";
pub const INVALID_FIELD: &str = "amqp:invalid-field";
pub const PRECONDITION_FAILED: &str = "amqp:precondition-failed";
pub const RESOURCE_LOCKED: &str = "amqp:resource-locked";
pub const RESOURCE_LIMIT_EXCEEDED: &str = "amqp:resource-limit-exceeded";
pub const MESSAGE_SIZE_EXCEEDED: &str = "amqp:link:message-size-exceeded";

pub const MESSAGE_LOCK_LOST: &str = "com.microsoft:message-lock-lost";
pub const SESSION_LOCK_LOST: &str = "com.microsoft:session-lock-lost";
pub const SESSION_CANNOT_BE_LOCKED: &str = "com.microsoft:session-cannot-be-locked";
pub const ENTITY_ALREADY_EXISTS: &str = "com.microsoft:entity-already-exists";
/// What Service Bus reports when no session could be granted in time.
pub const TIMEOUT: &str = "com.microsoft:timeout";

/// The condition symbol to report `error` as.
pub fn condition_for(error: &BrokerError) -> &'static str {
    match error {
        BrokerError::EntityNotFound
        | BrokerError::StaleEntityBinding
        | BrokerError::QueueNotFound
        | BrokerError::TopicNotFound
        | BrokerError::SubscriptionNotFound
        | BrokerError::RuleNotFound { .. }
        | BrokerError::MessageNotFound { .. }
        | BrokerError::MessageNotDeferred { .. }
        | BrokerError::MessageNotScheduled { .. } => NOT_FOUND,
        BrokerError::QueueAlreadyExists
        | BrokerError::TopicAlreadyExists
        | BrokerError::EntityAlreadyExists
        | BrokerError::SubscriptionAlreadyExists
        | BrokerError::RuleAlreadyExists { .. } => ENTITY_ALREADY_EXISTS,

        // The client's claim on the message is gone. Saying so precisely is what
        // lets an SDK stop trying to settle and wait for redelivery instead.
        BrokerError::MessageNotLocked { .. }
        | BrokerError::LockTokenMismatch { .. }
        | BrokerError::LockExpired { .. } => MESSAGE_LOCK_LOST,

        BrokerError::SessionLockNotHeld { .. } | BrokerError::SessionLockExpired { .. } => {
            SESSION_LOCK_LOST
        }
        // Someone else holds it. Distinct from a lost lock: the client should
        // wait for another session rather than reacquire this one.
        BrokerError::SessionAlreadyLocked { .. } => SESSION_CANNOT_BE_LOCKED,

        // The client used the entity in a way its configuration forbids, which
        // no retry fixes.
        BrokerError::SessionRequired
        | BrokerError::SessionNotSupported
        | BrokerError::DeadLetterQueueIsReserved
        | BrokerError::EntityPathReserved
        | BrokerError::SubscriptionSendNotAllowed
        | BrokerError::TopicReceiveNotSupported
        | BrokerError::TopicSessionNotSupported
        | BrokerError::EmptyMessageBatch
        | BrokerError::MessageBatchSessionMismatch
        | BrokerError::EmptyScheduledCancellation
        | BrokerError::DuplicateScheduledSequence { .. }
        | BrokerError::EmptyPeek
        | BrokerError::EmptyDeferredReceive
        | BrokerError::DeferredReceiveBatchTooLarge { .. }
        | BrokerError::DuplicateDeferredSequence { .. }
        | BrokerError::DeferredMessageSessionMismatch { .. } => NOT_ALLOWED,

        BrokerError::SubscriptionLimitExceeded { .. }
        | BrokerError::RuleLimitExceeded { .. }
        | BrokerError::SqlRuleLimitExceeded { .. }
        | BrokerError::RetainedCapacityExceeded { .. }
        | BrokerError::NamespaceRateExceeded { .. }
        | BrokerError::NamespaceBacklogFull { .. }
        | BrokerError::SequenceNumberExhausted
        | BrokerError::LockTokenExhausted
        | BrokerError::TransactionBudgetExceeded { .. }
        | BrokerError::ForwardingOutboxQuotaExceeded { .. }
        | BrokerError::ForwardingDestinationQuotaExceeded { .. }
        | BrokerError::ForwardingHopLimitExceeded { .. } => RESOURCE_LIMIT_EXCEEDED,

        BrokerError::MessageTooLarge { .. } => MESSAGE_SIZE_EXCEEDED,
        BrokerError::MessageIdTooLong { .. }
        | BrokerError::InvalidEntityBinding
        | BrokerError::EmptyRulePage
        | BrokerError::RulePageTooLarge { .. }
        | BrokerError::RuleConfig(_)
        | BrokerError::MessageContent(_)
        | BrokerError::TransactionUnsupportedAmqp { .. } => INVALID_FIELD,
        BrokerError::TransactionUnsupportedProfile
        | BrokerError::ForwardingCompletionRejected { .. }
        | BrokerError::ForwardingObligationNotPending { .. }
        | BrokerError::ForwardingDestinationNotAuthorized => NOT_ALLOWED,
        BrokerError::NamespaceLeaseConflict
        | BrokerError::ForwardingDeliveryConflict
        | BrokerError::ForwardingDestinationTerm { .. } => PRECONDITION_FAILED,
        BrokerError::QueueConfig(_)
        | BrokerError::TopicConfig(_)
        | BrokerError::SubscriptionConfig(_)
        | BrokerError::ForwardingOutboxLimitConflict { .. } => PRECONDITION_FAILED,

        // The node's clock disagrees with what it already applied. A client
        // retry can succeed once it settles, so this is locked rather than
        // fatal.
        BrokerError::ClockRegression { .. } => RESOURCE_LOCKED,

        // Nothing a client did. Corrupt indexes, unreadable records, and storage
        // failures are the broker's problem and are reported as its fault.
        BrokerError::DanglingIndexEntry { .. }
        | BrokerError::CapacityStateUnsupported
        | BrokerError::CapacityStateCorrupt
        | BrokerError::CapacityArithmeticCorrupt
        | BrokerError::CapacityUsageMissing
        | BrokerError::CapacityMessageUnsupported { .. }
        | BrokerError::CapacityWriterUnusable
        | BrokerError::DanglingSubscription { .. }
        | BrokerError::TopicTopologyCorrupt
        | BrokerError::EntityMetadataCorrupt
        | BrokerError::MalformedIndexKey
        | BrokerError::ScheduledEnqueueTimeMissing { .. }
        | BrokerError::Codec(_)
        | BrokerError::ForwardingOutboxCorrupt
        | BrokerError::ForwardingDestinationCorrupt
        | BrokerError::Identifier(_)
        | BrokerError::Storage(_) => INTERNAL_ERROR,
    }
}

/// Whether a client that waits and tries again could succeed.
pub fn is_retryable(error: &BrokerError) -> bool {
    matches!(
        error,
        BrokerError::SessionAlreadyLocked { .. }
            | BrokerError::ClockRegression { .. }
            | BrokerError::Storage(_)
    )
}

#[cfg(test)]
mod tests {
    use domain::{SequenceNumber, SessionId, Timestamp};

    use super::*;

    #[test]
    fn retained_test_policy_errors_are_not_healthy_quota_errors() {
        assert_eq!(
            condition_for(&BrokerError::RetainedCapacityExceeded {
                committed: 2,
                limit: 1
            }),
            RESOURCE_LIMIT_EXCEEDED
        );
        for error in [
            BrokerError::CapacityMessageUnsupported { version: 4 },
            BrokerError::CapacityWriterUnusable,
        ] {
            assert_eq!(condition_for(&error), INTERNAL_ERROR);
            assert!(!is_retryable(&error));
        }
    }

    fn session() -> SessionId {
        SessionId::new("cart-1").expect("a valid session id")
    }

    #[test]
    fn retained_authority_refusals_are_specific_and_nonretryable() {
        for (error, condition) in [
            (BrokerError::EntityNotFound, NOT_FOUND),
            (BrokerError::StaleEntityBinding, NOT_FOUND),
            (BrokerError::InvalidEntityBinding, INVALID_FIELD),
        ] {
            assert_eq!(condition_for(&error), condition);
            assert!(!is_retryable(&error));
        }
    }

    #[test]
    fn every_way_of_losing_a_message_lock_reports_the_same_condition() {
        let sequence = SequenceNumber::new(1);
        for error in [
            BrokerError::MessageNotLocked { sequence },
            BrokerError::LockTokenMismatch { sequence },
            BrokerError::LockExpired {
                sequence,
                locked_until: Timestamp::from_millis(1),
            },
        ] {
            assert_eq!(condition_for(&error), MESSAGE_LOCK_LOST, "{error}");
        }
    }

    #[test]
    fn a_held_session_is_distinct_from_a_lost_one() {
        // An SDK waits for a different session on one and reacquires on the
        // other, so collapsing them would hang a receiver.
        assert_eq!(
            condition_for(&BrokerError::SessionAlreadyLocked {
                session_id: session()
            }),
            SESSION_CANNOT_BE_LOCKED
        );
        assert_eq!(
            condition_for(&BrokerError::SessionLockNotHeld {
                session_id: session()
            }),
            SESSION_LOCK_LOST
        );
    }

    #[test]
    fn a_broken_index_is_reported_as_the_brokers_fault() {
        assert_eq!(
            condition_for(&BrokerError::EntityMetadataCorrupt),
            INTERNAL_ERROR
        );
        assert!(!is_retryable(&BrokerError::EntityMetadataCorrupt));
        assert_eq!(
            condition_for(&BrokerError::TopicTopologyCorrupt),
            INTERNAL_ERROR
        );
        assert!(!is_retryable(&BrokerError::TopicTopologyCorrupt));
        assert_eq!(
            condition_for(&BrokerError::MalformedIndexKey),
            INTERNAL_ERROR
        );
        assert_eq!(
            condition_for(&BrokerError::DanglingIndexEntry {
                sequence: SequenceNumber::new(1)
            }),
            INTERNAL_ERROR
        );
    }

    #[test]
    fn invalid_batch_shapes_are_not_retryable() {
        for error in [
            BrokerError::EmptyMessageBatch,
            BrokerError::MessageBatchSessionMismatch,
        ] {
            assert_eq!(condition_for(&error), NOT_ALLOWED);
            assert!(!is_retryable(&error));
        }
    }

    #[test]
    fn the_subscription_cap_is_a_resource_limit() {
        let error = BrokerError::SubscriptionLimitExceeded { maximum: 2_000 };
        assert_eq!(condition_for(&error), RESOURCE_LIMIT_EXCEEDED);
        assert!(!is_retryable(&error));
    }

    #[test]
    fn sequence_exhaustion_is_a_nonretryable_resource_limit() {
        let error = BrokerError::SequenceNumberExhausted;
        assert_eq!(condition_for(&error), RESOURCE_LIMIT_EXCEEDED);
        assert!(!is_retryable(&error));
    }

    #[test]
    fn lock_token_exhaustion_is_a_nonretryable_resource_limit() {
        let error = BrokerError::LockTokenExhausted;
        assert_eq!(condition_for(&error), RESOURCE_LIMIT_EXCEEDED);
        assert!(!is_retryable(&error));
    }

    #[test]
    fn an_overlong_message_identifier_is_an_invalid_wire_field() {
        assert_eq!(
            condition_for(&BrokerError::MessageIdTooLong {
                characters: domain::MAX_MESSAGE_ID_CHARACTERS + 1,
                maximum: domain::MAX_MESSAGE_ID_CHARACTERS,
            }),
            INVALID_FIELD
        );
    }

    #[test]
    fn a_misuse_of_the_entity_is_not_retryable() {
        for error in [
            BrokerError::SessionRequired,
            BrokerError::SessionNotSupported,
            BrokerError::SubscriptionSendNotAllowed,
            BrokerError::TopicReceiveNotSupported,
        ] {
            assert_eq!(condition_for(&error), NOT_ALLOWED);
            assert!(!is_retryable(&error), "{error} should not invite a retry");
        }
        assert!(is_retryable(&BrokerError::SessionAlreadyLocked {
            session_id: session()
        }));
    }
}
