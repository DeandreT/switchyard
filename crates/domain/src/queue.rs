use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Longest lock Service Bus accepts, and the value Switchyard enforces so that
/// a client cannot pin a message indefinitely.
pub const MAX_LOCK_DURATION_MILLIS: u64 = 5 * 60 * 1_000;
pub const DEFAULT_LOCK_DURATION_MILLIS: u64 = 60 * 1_000;
pub const DEFAULT_MAX_DELIVERY_COUNT: u32 = 10;
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 256 * 1024;
/// Service Bus default when duplicate detection is configured without an
/// explicit history window.
pub const DEFAULT_DUPLICATE_DETECTION_HISTORY_MILLIS: u64 = 10 * 60 * 1_000;
pub const MIN_DUPLICATE_DETECTION_HISTORY_MILLIS: u64 = 20 * 1_000;
pub const MAX_DUPLICATE_DETECTION_HISTORY_MILLIS: u64 = 7 * 24 * 60 * 60 * 1_000;
/// Finite queue sizes are whole mebibytes, the unit of Service Bus
/// `MaxSizeInMegabytes`.
pub const QUEUE_CAPACITY_GRANULARITY_BYTES: u64 = 1024 * 1024;
/// Largest finite queue: the Standard-tier 5,120 MB maximum.
pub const MAX_QUEUE_CAPACITY_BYTES: u64 = 5 * 1024 * QUEUE_CAPACITY_GRANULARITY_BYTES;

/// Mandatory entity-capacity mode of one queue profile. This is retained
/// entity size, not the per-message `max_message_bytes` limit.
///
/// Every legacy profile, every dead-letter shadow and every subscription
/// backing queue is [`QueueCapacity::NonFinite`]. Only an ordinary queue
/// without sessions or duplicate detection may be finite, and the mode itself
/// (finite or not) is fixed at creation; a finite size may change later.
/// A finite size is recorded profile state only: admission does not yet charge
/// or refuse retained bytes against it, and finite queues have no usage ledger.
/// Introducing that ledger (#27) must either rebuild usage for finite queues
/// created before it or explicitly fence them, and must define what an
/// `UpdateQueue` that shrinks the size below the retained bytes does.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueCapacity {
    #[default]
    NonFinite,
    /// Retained-size limit in bytes, kept verbatim until validation.
    Finite { max_size_bytes: u64 },
}

impl QueueCapacity {
    pub const fn is_finite(self) -> bool {
        matches!(self, Self::Finite { .. })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueConfig {
    pub lock_duration_millis: u64,
    pub max_delivery_count: u32,
    /// `None` means messages never expire, matching the Service Bus default of
    /// an effectively unbounded time to live.
    pub default_time_to_live_millis: Option<u64>,
    pub max_message_bytes: usize,
    /// When set, every message carries a session identifier and is only
    /// delivered to a receiver holding that session's lock. Ordering within a
    /// session is the only FIFO guarantee the broker makes.
    pub requires_session: bool,
    /// Whether repeated non-empty message identifiers are accepted but
    /// suppressed within this entity's configured history window.
    pub requires_duplicate_detection: bool,
    /// How long an accepted message identifier remains a duplicate.
    pub duplicate_detection_history_millis: u64,
    /// Service Bus `DeadLetteringOnMessageExpiration`. `true` moves a message
    /// whose time to live elapses into the dead-letter queue; `false` deletes
    /// it. Switchyard defaults to `true`, its long-standing behavior, rather
    /// than the Service Bus default of `false`.
    pub dead_lettering_on_message_expiration: bool,
    /// Entity capacity; see [`QueueCapacity`] for the accepted combinations.
    pub capacity: QueueCapacity,
}

/// Explicit replacement of a queue's default lifetime; an absent patch keeps it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueTimeToLiveUpdate {
    Finite { millis: u64 },
    Unlimited,
}

/// Partial settings update for an ordinary queue, not a topology change.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueConfigUpdate {
    pub lock_duration_millis: Option<u64>,
    pub max_delivery_count: Option<u32>,
    pub default_time_to_live_millis: Option<QueueTimeToLiveUpdate>,
    pub max_message_bytes: Option<usize>,
    pub requires_session: Option<bool>,
    pub requires_duplicate_detection: Option<bool>,
    pub duplicate_detection_history_millis: Option<u64>,
    pub dead_lettering_on_message_expiration: Option<bool>,
    /// Replacement capacity of the same mode; changing the mode refuses.
    pub capacity: Option<QueueCapacity>,
}

impl QueueConfigUpdate {
    pub fn apply(self, current: QueueConfig) -> Result<QueueConfig, QueueConfigError> {
        current.validate()?;
        if self
            .requires_session
            .is_some_and(|value| value != current.requires_session)
        {
            return Err(QueueConfigError::RequiresSessionImmutable);
        }
        if self
            .requires_duplicate_detection
            .is_some_and(|value| value != current.requires_duplicate_detection)
        {
            return Err(QueueConfigError::RequiresDuplicateDetectionImmutable);
        }
        if self
            .capacity
            .is_some_and(|value| value.is_finite() != current.capacity.is_finite())
        {
            return Err(QueueConfigError::CapacityModeImmutable);
        }
        QueueConfig {
            lock_duration_millis: self
                .lock_duration_millis
                .unwrap_or(current.lock_duration_millis),
            max_delivery_count: self
                .max_delivery_count
                .unwrap_or(current.max_delivery_count),
            default_time_to_live_millis: match self.default_time_to_live_millis {
                Some(QueueTimeToLiveUpdate::Finite { millis }) => Some(millis),
                Some(QueueTimeToLiveUpdate::Unlimited) => None,
                None => current.default_time_to_live_millis,
            },
            max_message_bytes: self.max_message_bytes.unwrap_or(current.max_message_bytes),
            duplicate_detection_history_millis: self
                .duplicate_detection_history_millis
                .unwrap_or(current.duplicate_detection_history_millis),
            dead_lettering_on_message_expiration: self
                .dead_lettering_on_message_expiration
                .unwrap_or(current.dead_lettering_on_message_expiration),
            capacity: self.capacity.unwrap_or(current.capacity),
            ..current
        }
        .validate()
    }

    /// Whether the frozen V1 update DTO can carry this patch without loss.
    pub(crate) fn is_legacy_representable(self) -> bool {
        self.dead_lettering_on_message_expiration.is_none() && self.capacity.is_none()
    }
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            lock_duration_millis: DEFAULT_LOCK_DURATION_MILLIS,
            max_delivery_count: DEFAULT_MAX_DELIVERY_COUNT,
            default_time_to_live_millis: None,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            requires_session: false,
            requires_duplicate_detection: false,
            duplicate_detection_history_millis: DEFAULT_DUPLICATE_DETECTION_HISTORY_MILLIS,
            dead_lettering_on_message_expiration: true,
            capacity: QueueCapacity::NonFinite,
        }
    }
}

impl QueueConfig {
    /// The shadow never expires messages, so its expiry policy is normalized
    /// to the legacy value. Its capacity is non-finite: a finite parent's size
    /// bounds the pair, never the shadow alone. The shadow profile therefore
    /// keeps its legacy bytes.
    pub(crate) fn dead_letter_shadow(self) -> Self {
        Self {
            max_delivery_count: u32::MAX,
            default_time_to_live_millis: None,
            requires_session: false,
            requires_duplicate_detection: false,
            dead_lettering_on_message_expiration: true,
            capacity: QueueCapacity::NonFinite,
            ..self
        }
    }

    /// Whether the legacy V1 profile record and proposal DTO represent this
    /// configuration exactly.
    pub(crate) fn is_legacy_representable(self) -> bool {
        self.dead_lettering_on_message_expiration && !self.capacity.is_finite()
    }

    pub fn validate(self) -> Result<Self, QueueConfigError> {
        if self.lock_duration_millis == 0 {
            return Err(QueueConfigError::LockDurationTooShort);
        }
        if self.lock_duration_millis > MAX_LOCK_DURATION_MILLIS {
            return Err(QueueConfigError::LockDurationTooLong {
                maximum_millis: MAX_LOCK_DURATION_MILLIS,
            });
        }
        if self.max_delivery_count == 0 {
            return Err(QueueConfigError::MaxDeliveryCountTooSmall);
        }
        if self.max_message_bytes == 0 {
            return Err(QueueConfigError::MaxMessageBytesTooSmall);
        }
        if self.default_time_to_live_millis == Some(0) {
            return Err(QueueConfigError::TimeToLiveTooShort);
        }
        if self.duplicate_detection_history_millis < MIN_DUPLICATE_DETECTION_HISTORY_MILLIS {
            return Err(QueueConfigError::DuplicateDetectionHistoryTooShort {
                minimum_millis: MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
            });
        }
        if self.duplicate_detection_history_millis > MAX_DUPLICATE_DETECTION_HISTORY_MILLIS {
            return Err(QueueConfigError::DuplicateDetectionHistoryTooLong {
                maximum_millis: MAX_DUPLICATE_DETECTION_HISTORY_MILLIS,
            });
        }
        if let QueueCapacity::Finite { max_size_bytes } = self.capacity {
            if max_size_bytes == 0
                || max_size_bytes % QUEUE_CAPACITY_GRANULARITY_BYTES != 0
                || max_size_bytes > MAX_QUEUE_CAPACITY_BYTES
            {
                return Err(QueueConfigError::CapacityOutOfRange {
                    granularity_bytes: QUEUE_CAPACITY_GRANULARITY_BYTES,
                    maximum_bytes: MAX_QUEUE_CAPACITY_BYTES,
                });
            }
            if self.requires_session {
                return Err(QueueConfigError::FiniteCapacityWithSessions);
            }
            if self.requires_duplicate_detection {
                return Err(QueueConfigError::FiniteCapacityWithDuplicateDetection);
            }
        }
        Ok(self)
    }
}

/// Per-entity replicated counters.
///
/// Sequence numbers and lock tokens are allocated here rather than generated
/// locally so that every replica applying the same command derives the same
/// identifiers.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueCounters {
    pub next_sequence: u64,
    pub next_lock_token: u64,
}

impl Default for QueueCounters {
    fn default() -> Self {
        Self {
            next_sequence: 1,
            next_lock_token: 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum QueueConfigError {
    #[error("lock duration must be at least one millisecond")]
    LockDurationTooShort,
    #[error("lock duration exceeds the {maximum_millis}-millisecond limit")]
    LockDurationTooLong { maximum_millis: u64 },
    #[error("maximum delivery count must be at least one")]
    MaxDeliveryCountTooSmall,
    #[error("maximum message size must be at least one byte")]
    MaxMessageBytesTooSmall,
    #[error("default time to live must be at least one millisecond when set")]
    TimeToLiveTooShort,
    #[error("duplicate-detection history must be at least {minimum_millis} milliseconds")]
    DuplicateDetectionHistoryTooShort { minimum_millis: u64 },
    #[error("duplicate-detection history cannot exceed {maximum_millis} milliseconds")]
    DuplicateDetectionHistoryTooLong { maximum_millis: u64 },
    #[error("requires_session cannot be changed after queue creation")]
    RequiresSessionImmutable,
    #[error("requires_duplicate_detection cannot be changed after queue creation")]
    RequiresDuplicateDetectionImmutable,
    #[error(
        "finite queue size must be a positive multiple of {granularity_bytes} bytes \
         up to {maximum_bytes} bytes"
    )]
    CapacityOutOfRange {
        granularity_bytes: u64,
        maximum_bytes: u64,
    },
    #[error("finite queue capacity is not supported with sessions")]
    FiniteCapacityWithSessions,
    #[error("finite queue capacity is not supported with duplicate detection")]
    FiniteCapacityWithDuplicateDetection,
    #[error("a queue's finite or non-finite capacity mode cannot be changed after creation")]
    CapacityModeImmutable,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_configuration_is_valid() {
        assert_eq!(
            QueueConfig::default().validate(),
            Ok(QueueConfig::default())
        );
    }

    #[test]
    fn rejects_a_lock_that_outlives_the_service_bus_limit() {
        let config = QueueConfig {
            lock_duration_millis: MAX_LOCK_DURATION_MILLIS + 1,
            ..QueueConfig::default()
        };
        assert_eq!(
            config.validate(),
            Err(QueueConfigError::LockDurationTooLong {
                maximum_millis: MAX_LOCK_DURATION_MILLIS
            })
        );
    }

    #[test]
    fn rejects_a_queue_that_can_never_deliver() {
        let config = QueueConfig {
            max_delivery_count: 0,
            ..QueueConfig::default()
        };
        assert_eq!(
            config.validate(),
            Err(QueueConfigError::MaxDeliveryCountTooSmall)
        );
    }

    #[test]
    fn counters_start_at_one() {
        let counters = QueueCounters::default();
        assert_eq!(counters.next_sequence, 1);
        assert_eq!(counters.next_lock_token, 1);
    }

    #[test]
    fn duplicate_detection_history_enforces_service_bus_bounds() {
        let too_short = QueueConfig {
            duplicate_detection_history_millis: MIN_DUPLICATE_DETECTION_HISTORY_MILLIS - 1,
            ..QueueConfig::default()
        };
        assert_eq!(
            too_short.validate(),
            Err(QueueConfigError::DuplicateDetectionHistoryTooShort {
                minimum_millis: MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
            })
        );

        let too_long = QueueConfig {
            duplicate_detection_history_millis: MAX_DUPLICATE_DETECTION_HISTORY_MILLIS + 1,
            ..QueueConfig::default()
        };
        assert_eq!(
            too_long.validate(),
            Err(QueueConfigError::DuplicateDetectionHistoryTooLong {
                maximum_millis: MAX_DUPLICATE_DETECTION_HISTORY_MILLIS,
            })
        );

        for history in [
            MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
            MAX_DUPLICATE_DETECTION_HISTORY_MILLIS,
        ] {
            assert!(
                QueueConfig {
                    duplicate_detection_history_millis: history,
                    ..QueueConfig::default()
                }
                .validate()
                .is_ok()
            );
        }
    }
}
