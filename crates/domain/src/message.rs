use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{CodecError, FilterProperties, SessionId, Timestamp, codec};

/// Maximum number of Unicode scalar values Service Bus accepts in a message
/// identifier. This is a character limit, not a UTF-8 byte limit.
pub const MAX_MESSAGE_ID_CHARACTERS: usize = 128;

/// Position of a message in its entity's total order. Allocated from a
/// replicated counter, never from a local generator.
#[derive(
    Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct SequenceNumber(u64);

impl SequenceNumber {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SequenceNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Identifies one delivery's claim on a message.
///
/// The token is drawn from a replicated per-entity counter so that every
/// replica derives the same value while applying the same command. It is not a
/// secret: the protocol edge is responsible for only handing a token to the
/// receiver that acquired it.
#[derive(
    Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct LockToken(u64);

impl LockToken {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for LockToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiveMode {
    PeekLock,
    ReceiveAndDelete,
}

impl ReceiveMode {
    pub const fn delivery_guarantee(self) -> DeliveryGuarantee {
        match self {
            Self::PeekLock => DeliveryGuarantee::AtLeastOnce,
            Self::ReceiveAndDelete => DeliveryGuarantee::AtMostOnce,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryGuarantee {
    AtLeastOnce,
    AtMostOnce,
}

/// Broker-visible state carried with a delivery or browse result.
///
/// A deferred message is temporarily locked while it is received by sequence
/// number. Persisting its origin in that lock is what makes abandon and lock
/// expiry put it back in the deferred set instead of making it visible to an
/// ordinary receiver. `Scheduled` is browse-only: a scheduled placeholder is
/// never locked or handed to a receiver.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOrigin {
    Ready,
    Deferred,
    /// Browse-only origin for a message that has not reached its scheduled
    /// enqueue time. Scheduled messages never carry delivery locks.
    Scheduled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadLetterReason {
    MaxDeliveryCountExceeded,
    TimeToLiveExpired,
    Application(String),
}

impl DeadLetterReason {
    /// The reason string the Service Bus SDKs expect to read back from a
    /// dead-lettered message.
    pub fn as_str(&self) -> &str {
        match self {
            Self::MaxDeliveryCountExceeded => "MaxDeliveryCountExceeded",
            Self::TimeToLiveExpired => "TTLExpiredException",
            Self::Application(reason) => reason,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeadLetterInfo {
    pub reason: DeadLetterReason,
    pub description: String,
    pub dead_lettered_at: Timestamp,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageState {
    Ready,
    Deferred,
    Scheduled,
    Locked {
        token: LockToken,
        locked_until: Timestamp,
        origin: DeliveryOrigin,
    },
    SessionLocked {
        token: LockToken,
        /// The next ordered expiry check, possibly behind the live deadline.
        check_at: Timestamp,
        origin: DeliveryOrigin,
        session_token: LockToken,
    },
}

/// The protocol-native representation of a message.
///
/// The broker treats these bytes as opaque durable data. Protocol adapters
/// retain normalized fields alongside them for routing, expiry, and settlement
/// decisions, then use the envelope to reconstruct the message without losing
/// protocol-specific metadata or body forms.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct MessageEnvelope {
    bytes: Vec<u8>,
    /// Protocol-neutral projection used only by subscription filters. Keeping
    /// it beside the opaque envelope lets the replicated state machine make the
    /// routing decision without learning how to decode AMQP.
    #[serde(rename = "filter_properties", with = "projection_only")]
    metadata: Box<EnvelopeMetadata>,
}

/// Boxed together so the overlay does not grow every envelope and delivery.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct EnvelopeMetadata {
    filter_properties: FilterProperties,
    /// Copy-local property values over the original bytes. V2..V4 message
    /// records carry them; commands never do. Both durable proposal capture and
    /// ordinary legacy serde refuse them instead of dropping copy changes.
    overlay: Vec<OverlayProperty>,
    removals: Vec<String>,
}

mod projection_only {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::EnvelopeMetadata;
    use crate::FilterProperties;

    pub(super) fn serialize<S: Serializer>(
        value: &EnvelopeMetadata,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if !value.overlay.is_empty() || !value.removals.is_empty() {
            return Err(serde::ser::Error::custom(
                "copy overlays require the versioned message codec",
            ));
        }
        value.filter_properties.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Box<EnvelopeMetadata>, D::Error> {
        Ok(Box::new(EnvelopeMetadata {
            filter_properties: FilterProperties::deserialize(deserializer)?,
            overlay: Vec::new(),
            removals: Vec::new(),
        }))
    }
}

/// One copy-local application-property value. The value is one encoded AMQP
/// value, so an explicit AMQP null is a value rather than a deletion. Names
/// are unique within an overlay, which keeps first-insertion order. A
/// disposition's property patch uses the same shape, where a repeated name
/// coalesces into its first position.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OverlayProperty {
    pub name: String,
    pub value: Vec<u8>,
}

impl MessageEnvelope {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            metadata: Box::default(),
        }
    }

    pub fn with_filter_properties(mut self, properties: FilterProperties) -> Self {
        self.metadata.filter_properties = properties;
        self
    }

    /// Data only here: the protocol edge renders the overlay over the
    /// original bytes on every read of the copy.
    pub fn with_overlay(mut self, overlay: Vec<OverlayProperty>) -> Self {
        self.metadata.overlay = overlay;
        self
    }

    pub fn filter_properties(&self) -> &FilterProperties {
        &self.metadata.filter_properties
    }

    pub fn overlay(&self) -> &[OverlayProperty] {
        &self.metadata.overlay
    }

    /// Explicit copy-local deletions, distinct from an encoded AMQP null.
    /// V4 alone can persist these; names must be unique and disjoint from SETs.
    pub fn removals(&self) -> &[String] {
        &self.metadata.removals
    }

    pub fn with_removals(mut self, removals: Vec<String>) -> Self {
        self.metadata.removals = removals;
        self
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

impl AsRef<[u8]> for MessageEnvelope {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl From<Vec<u8>> for MessageEnvelope {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(bytes)
    }
}

/// Stored format of a message record; see [`codec::message`]. Legacy sends
/// write V1, legacy content writes V2 and Azure-text content writes V3; a rewrite keeps the format a record
/// was read with, except that a property patch converts V1 to V2.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MessageRecordFormat {
    /// Body and optional envelope are stored side by side.
    V1,
    /// Raw bytes, or AMQP content without a duplicated body: a V2 record with
    /// an envelope keeps `body` empty and readers use the envelope instead.
    V2,
    /// V2 content layout with Azure-text filter IDs. The distinct version
    /// prevents older readers from silently accepting the new semantics.
    V3,
    /// Action copy content, including explicit deletions and retained ID mode.
    V4 { text_ids: bool },
}

impl MessageRecordFormat {
    pub fn uses_text_ids(self) -> bool {
        matches!(self, Self::V3 | Self::V4 { text_ids: true })
    }
}

/// Stored only through [`codec::message`], never the generic value codec.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MessageRecord {
    pub sequence: SequenceNumber,
    pub message_id: String,
    pub body: Vec<u8>,
    pub enqueued_at: Timestamp,
    /// Requested enqueue time for a scheduled send. This survives activation
    /// for protocol observability while `enqueued_at` is replaced with the
    /// actual activation time.
    pub scheduled_enqueue_at: Option<Timestamp>,
    /// Active messages expire at this deadline. For a scheduled placeholder,
    /// this temporarily records scheduled time plus effective TTL so activation
    /// can preserve the duration while rebasing it on the actual enqueue time.
    pub expires_at: Option<Timestamp>,
    pub delivery_count: u32,
    pub state: MessageState,
    /// Set exactly when the queue requires sessions.
    pub session_id: Option<SessionId>,
    /// Why the message was dead-lettered, once it lives in a dead-letter queue.
    ///
    /// Dead-lettered is not a state of its own: a message in a dead-letter
    /// queue is ready or locked like any other, which is what lets the same
    /// receive and settlement machinery drain it. This field is what remembers
    /// how it got there.
    pub dead_letter: Option<DeadLetterInfo>,
    /// The lossless protocol-native message, when the ingress adapter supplied
    /// one. Non-protocol producers have no envelope.
    pub envelope: Option<MessageEnvelope>,
    pub format: MessageRecordFormat,
}

impl MessageRecord {
    /// Decodes a stored message in any supported record format.
    pub fn decode(envelope: &[u8]) -> Result<Self, CodecError> {
        codec::message::decode(envelope)
    }

    /// A message with no configured lifetime never expires, which is the
    /// Service Bus default.
    pub fn is_expired_at(&self, now: Timestamp) -> bool {
        self.expires_at.is_some_and(|expires_at| expires_at <= now)
    }

    pub fn dead_letter_info(&self) -> Option<&DeadLetterInfo> {
        self.dead_letter.as_ref()
    }
}

/// One message handed to a receiver.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "local-primary-replies", derive(Serialize, Deserialize))]
pub struct Delivery {
    pub sequence: SequenceNumber,
    pub message_id: String,
    pub body: Vec<u8>,
    pub enqueued_at: Timestamp,
    pub scheduled_enqueue_at: Option<Timestamp>,
    pub expires_at: Option<Timestamp>,
    pub delivery_count: u32,
    /// Whether this was active, deferred, or a browse-only scheduled result.
    pub origin: DeliveryOrigin,
    /// Absent in receive-and-delete, where the message is already gone.
    pub lock: Option<DeliveryLock>,
    /// The session this message was delivered from, on a session queue.
    pub session_id: Option<SessionId>,
    /// Why the message was dead-lettered, when it came from a dead-letter
    /// queue.
    pub dead_letter: Option<DeadLetterInfo>,
    /// The lossless protocol-native message, when one accompanied the send.
    #[cfg_attr(
        feature = "local-primary-replies",
        serde(with = "crate::local_primary_reply::envelope")
    )]
    pub envelope: Option<MessageEnvelope>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "local-primary-replies", derive(Serialize, Deserialize))]
pub struct DeliveryLock {
    pub token: LockToken,
    pub locked_until: Timestamp,
    /// Effective duration used to create this lock, after applying any
    /// per-receive override.
    pub lock_duration_millis: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(expires_at: Option<Timestamp>) -> MessageRecord {
        MessageRecord {
            sequence: SequenceNumber::new(1),
            message_id: String::from("m-1"),
            body: Vec::new(),
            enqueued_at: Timestamp::from_millis(0),
            scheduled_enqueue_at: None,
            expires_at,
            delivery_count: 0,
            state: MessageState::Ready,
            session_id: None,
            dead_letter: None,
            envelope: None,
            format: MessageRecordFormat::V1,
        }
    }

    #[test]
    fn a_message_without_a_lifetime_never_expires() {
        assert!(!record(None).is_expired_at(Timestamp::from_millis(u64::MAX)));
    }

    #[test]
    fn expiry_is_inclusive_of_the_deadline() {
        let record = record(Some(Timestamp::from_millis(100)));
        assert!(!record.is_expired_at(Timestamp::from_millis(99)));
        assert!(record.is_expired_at(Timestamp::from_millis(100)));
    }

    #[test]
    fn a_message_round_trips_through_version_one() -> Result<(), CodecError> {
        let original = MessageRecord {
            session_id: Some(SessionId::new("cart-1").expect("a valid session id")),
            ..record(None)
        };
        let envelope = codec::message::encode(&original)?;
        assert_eq!(envelope.first(), Some(&codec::VALUE_FORMAT_V1));
        assert_eq!(MessageRecord::decode(&envelope)?, original);
        Ok(())
    }

    #[test]
    fn a_protocol_envelope_round_trips_through_version_one() -> Result<(), CodecError> {
        let original = MessageRecord {
            envelope: Some(MessageEnvelope::new(vec![
                0, 0x53, 0x77, 0xa1, 3, b'a', b'm', b'q',
            ])),
            ..record(None)
        };
        let encoded = codec::message::encode(&original)?;

        assert_eq!(encoded.first(), Some(&codec::VALUE_FORMAT_V1));
        assert_eq!(MessageRecord::decode(&encoded)?, original);
        Ok(())
    }

    #[test]
    fn a_newer_message_format_is_rejected() {
        assert_eq!(
            MessageRecord::decode(&[codec::message::VALUE_FORMAT_V4 + 1, 0]),
            Err(CodecError::UnsupportedVersion {
                version: codec::message::VALUE_FORMAT_V4 + 1,
            })
        );
    }

    #[test]
    fn receive_modes_map_to_their_delivery_guarantees() {
        assert_eq!(
            ReceiveMode::PeekLock.delivery_guarantee(),
            DeliveryGuarantee::AtLeastOnce
        );
        assert_eq!(
            ReceiveMode::ReceiveAndDelete.delivery_guarantee(),
            DeliveryGuarantee::AtMostOnce
        );
    }
}
