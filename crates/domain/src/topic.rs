use serde::{Deserialize, Serialize};
use thiserror::Error;

mod updates;
pub use updates::{SubscriptionConfigUpdate, TopicConfigUpdate};

use crate::{
    DEFAULT_DUPLICATE_DETECTION_HISTORY_MILLIS, DEFAULT_LOCK_DURATION_MILLIS,
    DEFAULT_MAX_DELIVERY_COUNT, DEFAULT_MAX_MESSAGE_BYTES, MAX_DUPLICATE_DETECTION_HISTORY_MILLIS,
    MAX_LOCK_DURATION_MILLIS, MIN_DUPLICATE_DETECTION_HISTORY_MILLIS, QueueCapacity, QueueConfig,
};

/// Maximum durable subscriptions on one Standard-tier topic.
pub const MAX_TOPIC_SUBSCRIPTIONS: usize = 2_000;

/// Mandatory entity-capacity mode of one topic profile. Topics are non-finite
/// only: a finite topic would bound every subscription copy and schedule under
/// one parent usage ledger, which does not exist, so it is not representable.
/// Subscription backing queues and their dead-letter shadows are therefore
/// always [`QueueCapacity::NonFinite`](crate::QueueCapacity::NonFinite).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopicCapacity {
    #[default]
    NonFinite,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TopicConfig {
    /// `None` means messages do not expire at the topic boundary.
    pub default_time_to_live_millis: Option<u64>,
    pub max_message_bytes: usize,
    /// Creation-only: suppress repeated nonempty identifiers at topic acceptance.
    pub requires_duplicate_detection: bool,
    /// Creation-only history window; validated even when detection is disabled.
    pub duplicate_detection_history_millis: u64,
    /// Entity capacity, distinct from `max_message_bytes`.
    pub capacity: TopicCapacity,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            default_time_to_live_millis: None,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            requires_duplicate_detection: false,
            duplicate_detection_history_millis: DEFAULT_DUPLICATE_DETECTION_HISTORY_MILLIS,
            capacity: TopicCapacity::NonFinite,
        }
    }
}

impl TopicConfig {
    pub fn validate(self) -> Result<Self, TopicConfigError> {
        if self.default_time_to_live_millis == Some(0) {
            return Err(TopicConfigError::TimeToLiveTooShort);
        }
        if self.max_message_bytes == 0 {
            return Err(TopicConfigError::MaxMessageBytesTooSmall);
        }
        if self.duplicate_detection_history_millis < MIN_DUPLICATE_DETECTION_HISTORY_MILLIS {
            return Err(TopicConfigError::DuplicateDetectionHistoryTooShort {
                minimum_millis: MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
            });
        }
        if self.duplicate_detection_history_millis > MAX_DUPLICATE_DETECTION_HISTORY_MILLIS {
            return Err(TopicConfigError::DuplicateDetectionHistoryTooLong {
                maximum_millis: MAX_DUPLICATE_DETECTION_HISTORY_MILLIS,
            });
        }
        Ok(self)
    }

    pub(crate) fn is_legacy_representable(self) -> bool {
        !self.requires_duplicate_detection
            && self.duplicate_detection_history_millis == DEFAULT_DUPLICATE_DETECTION_HISTORY_MILLIS
    }
}

/// Receive-side settings for one subscription.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionConfig {
    pub lock_duration_millis: u64,
    pub max_delivery_count: u32,
    pub default_time_to_live_millis: Option<u64>,
    /// Same meaning and default as [`QueueConfig::dead_lettering_on_message_expiration`];
    /// stored only in the backing queue profile.
    pub dead_lettering_on_message_expiration: bool,
    /// Service Bus `DeadLetteringOnFilterEvaluationExceptions`. `true` gives a
    /// message whose SQL rules failed to evaluate, without any rule matching,
    /// one dead-lettered copy; `false` discards that copy. Independent of the
    /// expiry setting and stored only in the topic membership record.
    pub dead_lettering_on_filter_evaluation_exceptions: bool,
    /// Creation-only: each delivered copy must belong to a held session.
    #[serde(default)]
    pub requires_session: bool,
}

impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            lock_duration_millis: DEFAULT_LOCK_DURATION_MILLIS,
            max_delivery_count: DEFAULT_MAX_DELIVERY_COUNT,
            default_time_to_live_millis: None,
            dead_lettering_on_message_expiration: true,
            dead_lettering_on_filter_evaluation_exceptions: true,
            requires_session: false,
        }
    }
}

impl SubscriptionConfig {
    pub fn validate(self) -> Result<Self, SubscriptionConfigError> {
        if self.lock_duration_millis == 0 {
            return Err(SubscriptionConfigError::LockDurationTooShort);
        }
        if self.lock_duration_millis > MAX_LOCK_DURATION_MILLIS {
            return Err(SubscriptionConfigError::LockDurationTooLong {
                maximum_millis: MAX_LOCK_DURATION_MILLIS,
            });
        }
        if self.max_delivery_count == 0 {
            return Err(SubscriptionConfigError::MaxDeliveryCountTooSmall);
        }
        if self.default_time_to_live_millis == Some(0) {
            return Err(SubscriptionConfigError::TimeToLiveTooShort);
        }
        Ok(self)
    }

    pub(crate) fn queue_config(self, topic: TopicConfig) -> QueueConfig {
        QueueConfig {
            lock_duration_millis: self.lock_duration_millis,
            max_delivery_count: self.max_delivery_count,
            default_time_to_live_millis: self.default_time_to_live_millis,
            max_message_bytes: topic.max_message_bytes,
            requires_session: self.requires_session,
            requires_duplicate_detection: false,
            dead_lettering_on_message_expiration: self.dead_lettering_on_message_expiration,
            capacity: QueueCapacity::NonFinite,
            ..QueueConfig::default()
        }
    }

    /// The subscription settings a backing queue profile and its membership
    /// record hold. Callers still prove the backing equals `queue_config` of
    /// the result.
    pub(crate) fn from_profile(
        backing: QueueConfig,
        dead_lettering_on_filter_evaluation_exceptions: bool,
    ) -> Self {
        Self {
            lock_duration_millis: backing.lock_duration_millis,
            max_delivery_count: backing.max_delivery_count,
            default_time_to_live_millis: backing.default_time_to_live_millis,
            dead_lettering_on_message_expiration: backing.dead_lettering_on_message_expiration,
            dead_lettering_on_filter_evaluation_exceptions,
            requires_session: backing.requires_session,
        }
    }

    /// Whether the legacy V1 creation DTO represents this configuration exactly.
    pub(crate) fn is_legacy_representable(self) -> bool {
        self.dead_lettering_on_message_expiration
            && self.dead_lettering_on_filter_evaluation_exceptions
            && !self.requires_session
    }
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum TopicConfigError {
    #[error("default time to live must be at least one millisecond when set")]
    TimeToLiveTooShort,
    #[error("maximum message size must be at least one byte")]
    MaxMessageBytesTooSmall,
    #[error("duplicate detection history must be at least {minimum_millis} milliseconds")]
    DuplicateDetectionHistoryTooShort { minimum_millis: u64 },
    #[error("duplicate detection history exceeds {maximum_millis} milliseconds")]
    DuplicateDetectionHistoryTooLong { maximum_millis: u64 },
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum SubscriptionConfigError {
    #[error("lock duration must be at least one millisecond")]
    LockDurationTooShort,
    #[error("lock duration exceeds the {maximum_millis}-millisecond limit")]
    LockDurationTooLong { maximum_millis: u64 },
    #[error("maximum delivery count must be at least one")]
    MaxDeliveryCountTooSmall,
    #[error("default time to live must be at least one millisecond when set")]
    TimeToLiveTooShort,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_topic_and_subscription_configs_are_valid() {
        assert_eq!(
            TopicConfig::default().validate(),
            Ok(TopicConfig::default())
        );
        assert_eq!(
            SubscriptionConfig::default().validate(),
            Ok(SubscriptionConfig::default())
        );
    }

    #[test]
    fn subscription_validation_matches_queue_receive_bounds() {
        assert_eq!(
            SubscriptionConfig {
                lock_duration_millis: MAX_LOCK_DURATION_MILLIS + 1,
                ..SubscriptionConfig::default()
            }
            .validate(),
            Err(SubscriptionConfigError::LockDurationTooLong {
                maximum_millis: MAX_LOCK_DURATION_MILLIS,
            })
        );
        assert_eq!(
            SubscriptionConfig {
                max_delivery_count: 0,
                ..SubscriptionConfig::default()
            }
            .validate(),
            Err(SubscriptionConfigError::MaxDeliveryCountTooSmall)
        );
    }
}
