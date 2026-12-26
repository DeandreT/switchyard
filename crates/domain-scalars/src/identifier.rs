use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use thiserror::Error;

pub const MAX_NAMESPACE_NAME_BYTES: usize = 50;
/// Maximum bytes in a caller-controlled queue or topic path.
pub const MAX_ENTITY_PATH_BYTES: usize = 260;
/// The Service Bus subscription-name limit.
pub const MAX_SUBSCRIPTION_NAME_CHARACTERS: usize = 50;
/// Suffix naming an entity's dead-letter queue, per the Service Bus path model.
pub const DEAD_LETTER_QUEUE_SUFFIX: &str = "/$deadletterqueue";

pub const SUBSCRIPTION_PATH_SEGMENT: &str = "/subscriptions/";
pub const SUBSCRIPTION_COLLECTION_SUFFIX: &str = "/subscriptions";
pub const MANAGEMENT_SUFFIX: &str = "/$management";
pub const MAX_INTERNAL_ENTITY_PATH_BYTES: usize = MAX_ENTITY_PATH_BYTES
    + SUBSCRIPTION_PATH_SEGMENT.len()
    + MAX_SUBSCRIPTION_NAME_CHARACTERS
    + DEAD_LETTER_QUEUE_SUFFIX.len();

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct NamespaceName(String);

impl NamespaceName {
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let mut value = value.into();
        validate_identifier("namespace", &value, MAX_NAMESPACE_NAME_BYTES)?;
        value.make_ascii_lowercase();
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for NamespaceName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for NamespaceName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct EntityPath(String);

pub fn primary(path: &EntityPath) -> bool {
    !path.is_subscription() && !path.is_dead_letter_queue() && !path.is_management()
}

impl EntityPath {
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let mut value = value.into();
        validate_identifier("entity path", &value, MAX_ENTITY_PATH_BYTES)?;
        value.make_ascii_lowercase();
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Rehydrates a broker-owned composite path whose individually validated
    /// topic and subscription components may exceed the top-level name bound
    /// once their well-known path segments are joined.
    pub fn from_internal(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let mut value = value.into();
        validate_identifier("entity path", &value, MAX_INTERNAL_ENTITY_PATH_BYTES)?;
        value.make_ascii_lowercase();

        if value.len() > MAX_ENTITY_PATH_BYTES && !is_valid_oversized_internal_entity_path(&value) {
            return Err(IdentifierError::TooLong {
                kind: "entity path",
                maximum: MAX_ENTITY_PATH_BYTES,
            });
        }

        Ok(Self(value))
    }

    /// The dead-letter queue that shadows this entity.
    ///
    /// Top-level names and subscription names are validated separately, so the
    /// broker-owned composite address has room for this well-known suffix.
    pub fn dead_letter_queue(&self) -> Result<Self, IdentifierError> {
        Self::from_internal(format!("{}{DEAD_LETTER_QUEUE_SUFFIX}", self.0))
    }

    /// Whether this path names a dead-letter queue. Such paths are reserved:
    /// they exist as shadows of their parent, never created or sent to
    /// directly.
    pub fn is_dead_letter_queue(&self) -> bool {
        self.0
            .to_ascii_lowercase()
            .ends_with(DEAD_LETTER_QUEUE_SUFFIX)
    }

    /// Whether this path occupies the reserved subscription-address shape.
    pub fn is_subscription(&self) -> bool {
        let lowercase = self.0.to_ascii_lowercase();
        lowercase.contains(SUBSCRIPTION_PATH_SEGMENT)
            || lowercase.ends_with(SUBSCRIPTION_COLLECTION_SUFFIX)
    }

    /// Whether this path collides with the entity-local AMQP management node.
    pub fn is_management(&self) -> bool {
        self.0.to_ascii_lowercase().ends_with(MANAGEMENT_SUFFIX)
    }

    /// The canonical storage and protocol path of a subscription below this
    /// topic. Both validated components and the well-known segment are already
    /// ASCII case-folded.
    pub fn subscription(&self, name: &SubscriptionName) -> Result<Self, IdentifierError> {
        Self::from_internal(format!(
            "{}{SUBSCRIPTION_PATH_SEGMENT}{}",
            self.0,
            name.as_str()
        ))
    }
}

impl<'de> Deserialize<'de> for EntityPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::from_internal(value).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for EntityPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// One durable subscription below a topic.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct SubscriptionName(String);

impl SubscriptionName {
    pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
        let mut value = value.into();
        if value.is_empty() {
            return Err(IdentifierError::Empty {
                kind: "subscription name",
            });
        }
        if value.chars().count() > MAX_SUBSCRIPTION_NAME_CHARACTERS {
            return Err(IdentifierError::TooManyCharacters {
                kind: "subscription name",
                maximum: MAX_SUBSCRIPTION_NAME_CHARACTERS,
            });
        }
        let mut characters = value.chars();
        let first = characters
            .next()
            .expect("an empty subscription name was rejected above");
        let last = value
            .chars()
            .next_back()
            .expect("an empty subscription name was rejected above");
        if !first.is_ascii_alphanumeric()
            || !last.is_ascii_alphanumeric()
            || !value
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || ".-_".contains(character))
        {
            return Err(IdentifierError::RestrictedCharacter {
                kind: "subscription name",
            });
        }
        value.make_ascii_lowercase();
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for SubscriptionName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for SubscriptionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum IdentifierError {
    #[error("{kind} cannot be empty")]
    Empty { kind: &'static str },
    #[error("{kind} exceeds its {maximum}-byte limit")]
    TooLong { kind: &'static str, maximum: usize },
    #[error("{kind} exceeds its {maximum}-character limit")]
    TooManyCharacters { kind: &'static str, maximum: usize },
    #[error("{kind} contains a control character")]
    ControlCharacter { kind: &'static str },
    #[error("{kind} contains a restricted character")]
    RestrictedCharacter { kind: &'static str },
}

/// Rejecting control characters is what lets the storage key encoding use a
/// zero byte to terminate the namespace and entity path segments. Without it,
/// a crafted name could forge the key of another entity.
pub fn validate_identifier(
    kind: &'static str,
    value: &str,
    maximum: usize,
) -> Result<(), IdentifierError> {
    if value.is_empty() {
        return Err(IdentifierError::Empty { kind });
    }
    if value.len() > maximum {
        return Err(IdentifierError::TooLong { kind, maximum });
    }
    if value.chars().any(char::is_control) {
        return Err(IdentifierError::ControlCharacter { kind });
    }
    Ok(())
}

/// Paths longer than the public entity-name limit can only be assembled by
/// the broker from separately validated caller-controlled components.
fn is_valid_oversized_internal_entity_path(value: &str) -> bool {
    let (path, has_dead_letter_suffix) = value
        .strip_suffix(DEAD_LETTER_QUEUE_SUFFIX)
        .map_or((value, false), |parent| (parent, true));

    if let Some((topic, subscription)) = path.split_once(SUBSCRIPTION_PATH_SEGMENT) {
        return is_valid_top_level_entity_path(topic)
            && SubscriptionName::new(subscription).is_ok();
    }

    has_dead_letter_suffix && is_valid_top_level_entity_path(path)
}

fn is_valid_top_level_entity_path(value: &str) -> bool {
    validate_identifier("entity path", value, MAX_ENTITY_PATH_BYTES).is_ok()
        && !value.ends_with(DEAD_LETTER_QUEUE_SUFFIX)
        && !value.contains(SUBSCRIPTION_PATH_SEGMENT)
        && !value.ends_with(SUBSCRIPTION_COLLECTION_SUFFIX)
        && !value.ends_with(MANAGEMENT_SUFFIX)
}
