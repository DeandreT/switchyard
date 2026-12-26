pub use domain_scalars::queue::*;
use serde::{Deserialize, Serialize};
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
