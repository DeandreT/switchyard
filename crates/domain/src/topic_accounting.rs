//! Canonical records for an isolated parent topic ledger. This module does not
//! create a topic, admit a send, or validate the live broker's ownership.

use std::num::NonZeroU64;

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::{
    EntityPath, MAX_SUBSCRIPTION_NAME_CHARACTERS, NamespaceName, SequenceNumber, SubscriptionName,
    keys,
};

mod lifecycle;
mod physical;
pub use lifecycle::{TopicLedger, TopicLedgerError};
pub use physical::PhysicalChargeRow;

pub(crate) const USAGE_TAG: u8 = 0x15;
pub(crate) const CHARGE_TAG: u8 = 0x16;

const USAGE_MAGIC: &[u8; 4] = b"SYTU";
const CHARGE_MAGIC: &[u8; 4] = b"SYTC";
const VERSION: u16 = 1;
const FINITE_USAGE_VERSION: u16 = 2;
const HEADER_BYTES: usize = 6;
const DIGEST_BYTES: usize = 32;
const DIGEST_SCOPE: &[u8] = b"switchyard topic ledger v1\0";

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum TopicAccountingError {
    #[error("not a canonical primary topic or physical charge identity")]
    InvalidIdentity,
    #[error("unsupported topic accounting record version")]
    UnsupportedVersion,
    #[error("corrupt topic accounting record")]
    CorruptRecord,
    #[error("topic accounting record belongs to a different topic or subscription generation")]
    WrongGeneration,
    #[error("topic accounting totals overflowed or underflowed")]
    Arithmetic,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicOwner {
    namespace: NamespaceName,
    topic: EntityPath,
    generation: NonZeroU64,
}

impl TopicOwner {
    pub fn new(
        namespace: NamespaceName,
        topic: EntityPath,
        generation: NonZeroU64,
    ) -> Result<Self, TopicAccountingError> {
        if topic.is_subscription()
            || topic.is_dead_letter_queue()
            || topic.is_management()
            || !EntityPath::new(topic.as_str()).is_ok_and(|canonical| canonical == topic)
        {
            return Err(TopicAccountingError::InvalidIdentity);
        }
        Ok(Self {
            namespace,
            topic,
            generation,
        })
    }

    pub fn usage_key(&self) -> Vec<u8> {
        keys::entity_scope(USAGE_TAG, &self.namespace, &self.topic)
    }

    pub fn charge_prefix(&self) -> Vec<u8> {
        keys::entity_scope(CHARGE_TAG, &self.namespace, &self.topic)
    }

    pub fn charge_key(&self, id: &ChargeId) -> Vec<u8> {
        let mut key = self.charge_location_prefix(id.location());
        key.extend_from_slice(&id.sequence.as_u64().to_be_bytes());
        key
    }

    fn charge_location_prefix(&self, location: &ChargeLocation) -> Vec<u8> {
        let mut key = self.charge_prefix();
        match location {
            ChargeLocation::Scheduled => key.push(0),
            ChargeLocation::Subscription(child) | ChargeLocation::DeadLetter(child) => {
                key.push(if matches!(location, ChargeLocation::Subscription(_)) {
                    1
                } else {
                    2
                });
                key.extend_from_slice(child.as_str().as_bytes());
                key.push(0);
            }
        }
        key
    }

    pub fn parse_charge_key(&self, key: &[u8]) -> Result<ChargeId, TopicAccountingError> {
        let invalid = TopicAccountingError::InvalidIdentity;
        let suffix = key
            .strip_prefix(self.charge_prefix().as_slice())
            .ok_or(invalid)?;
        let (tag, tail) = suffix.split_first().ok_or(invalid)?;
        let (child, sequence) = tail.split_last_chunk::<8>().ok_or(invalid)?;
        let location = match tag {
            0 if child.is_empty() => ChargeLocation::Scheduled,
            1 | 2 => {
                let name = child.strip_suffix(&[0]).ok_or(invalid)?;
                // Subscription names consist only of ASCII characters.
                if name.len() > MAX_SUBSCRIPTION_NAME_CHARACTERS {
                    return Err(invalid);
                }
                let name = std::str::from_utf8(name).map_err(|_| invalid)?;
                let child = SubscriptionName::new(name).map_err(|_| invalid)?;
                if *tag == 1 {
                    ChargeLocation::Subscription(child)
                } else {
                    ChargeLocation::DeadLetter(child)
                }
            }
            _ => return Err(invalid),
        };
        let id = ChargeId::new(location, SequenceNumber::new(u64::from_be_bytes(*sequence)))?;
        if self.charge_key(&id) != key {
            return Err(invalid);
        }
        Ok(id)
    }
}

/// The physical copy's endpoint, not a message ID or a fan-out estimate.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ChargeLocation {
    Scheduled,
    Subscription(SubscriptionName),
    DeadLetter(SubscriptionName),
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ChargeId {
    location: ChargeLocation,
    sequence: SequenceNumber,
}

impl ChargeId {
    pub fn new(
        location: ChargeLocation,
        sequence: SequenceNumber,
    ) -> Result<Self, TopicAccountingError> {
        if sequence.as_u64() == 0 {
            return Err(TopicAccountingError::InvalidIdentity);
        }
        Ok(Self { location, sequence })
    }

    pub fn location(&self) -> &ChargeLocation {
        &self.location
    }

    pub fn sequence(&self) -> SequenceNumber {
        self.sequence
    }
}

/// Sum of exact message/index bytes plus a count of their charge records.
/// Excludes the ledger itself and does not predict a future disk footprint.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TopicUsage {
    bytes: u64,
    charges: u64,
}

impl TopicUsage {
    pub fn new(bytes: u64, charges: u64) -> Result<Self, TopicAccountingError> {
        if (charges == 0 && bytes != 0) || bytes < charges {
            return Err(TopicAccountingError::CorruptRecord);
        }
        Ok(Self { bytes, charges })
    }

    pub fn bytes(self) -> u64 {
        self.bytes
    }

    pub fn charges(self) -> u64 {
        self.charges
    }

    /// Coalesced before/final totals, not an ordered or saturating mutation sum.
    pub fn checked_replace(self, removed: Self, added: Self) -> Result<Self, TopicAccountingError> {
        let arithmetic = TopicAccountingError::Arithmetic;
        let remaining = Self::new(
            self.bytes.checked_sub(removed.bytes).ok_or(arithmetic)?,
            self.charges
                .checked_sub(removed.charges)
                .ok_or(arithmetic)?,
        )?;
        Self::new(
            remaining.bytes.checked_add(added.bytes).ok_or(arithmetic)?,
            remaining
                .charges
                .checked_add(added.charges)
                .ok_or(arithmetic)?,
        )
    }

    pub fn encode(self, owner: &TopicOwner) -> Vec<u8> {
        encode(
            USAGE_MAGIC,
            VERSION,
            &owner.usage_key(),
            [owner.generation.get(), self.bytes, self.charges],
        )
    }

    pub fn decode(owner: &TopicOwner, bytes: &[u8]) -> Result<Self, TopicAccountingError> {
        let [generation, bytes, charges] = decode(USAGE_MAGIC, VERSION, &owner.usage_key(), bytes)?;
        check_generation(owner, generation)?;
        Self::new(bytes, charges)
    }

    fn encode_profile(self, owner: &TopicOwner, limit: Option<NonZeroU64>) -> Vec<u8> {
        match limit {
            None => self.encode(owner),
            Some(limit) => encode(
                USAGE_MAGIC,
                FINITE_USAGE_VERSION,
                &owner.usage_key(),
                [
                    owner.generation.get(),
                    self.bytes,
                    self.charges,
                    limit.get(),
                ],
            ),
        }
    }

    fn decode_profile(
        owner: &TopicOwner,
        input: &[u8],
    ) -> Result<(Self, Option<NonZeroU64>), TopicAccountingError> {
        if input.get(4..6) != Some(&FINITE_USAGE_VERSION.to_be_bytes()) {
            return Ok((Self::decode(owner, input)?, None));
        }
        let [generation, bytes, charges, limit] =
            decode(USAGE_MAGIC, FINITE_USAGE_VERSION, &owner.usage_key(), input)?;
        check_generation(owner, generation)?;
        let limit = NonZeroU64::new(limit).ok_or(TopicAccountingError::CorruptRecord)?;
        if bytes > limit.get() {
            return Err(TopicAccountingError::CorruptRecord);
        }
        Ok((Self::new(bytes, charges)?, Some(limit)))
    }
}

/// The current encoded bytes for one physical scheduled or fan-out copy.
/// A subscription or its DLQ must carry the child generation as well.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicCharge {
    bytes: NonZeroU64,
    child_generation: Option<NonZeroU64>,
}

impl TopicCharge {
    pub fn new(bytes: NonZeroU64, child_generation: Option<NonZeroU64>) -> Self {
        Self {
            bytes,
            child_generation,
        }
    }

    pub fn bytes(self) -> NonZeroU64 {
        self.bytes
    }

    pub fn child_generation(self) -> Option<NonZeroU64> {
        self.child_generation
    }

    pub fn encode(
        self,
        owner: &TopicOwner,
        id: &ChargeId,
    ) -> Result<Vec<u8>, TopicAccountingError> {
        self.check_location(id)?;
        Ok(encode(
            CHARGE_MAGIC,
            VERSION,
            &owner.charge_key(id),
            [
                owner.generation.get(),
                self.child_generation.map_or(0, NonZeroU64::get),
                self.bytes.get(),
            ],
        ))
    }

    pub fn decode(
        owner: &TopicOwner,
        id: &ChargeId,
        expected_child_generation: Option<NonZeroU64>,
        input: &[u8],
    ) -> Result<Self, TopicAccountingError> {
        let [generation, child_generation, bytes] =
            decode(CHARGE_MAGIC, VERSION, &owner.charge_key(id), input)?;
        check_generation(owner, generation)?;
        let bytes = NonZeroU64::new(bytes).ok_or(TopicAccountingError::CorruptRecord)?;
        let charge = Self::new(bytes, NonZeroU64::new(child_generation));
        charge.check_location(id)?;
        if charge.child_generation != expected_child_generation {
            return Err(TopicAccountingError::WrongGeneration);
        }
        Ok(charge)
    }

    fn check_location(self, id: &ChargeId) -> Result<(), TopicAccountingError> {
        let requires_child = !matches!(id.location, ChargeLocation::Scheduled);
        if self.child_generation.is_some() != requires_child {
            return Err(TopicAccountingError::CorruptRecord);
        }
        Ok(())
    }
}

fn check_generation(owner: &TopicOwner, stored: u64) -> Result<(), TopicAccountingError> {
    if owner.generation.get() != stored {
        return Err(TopicAccountingError::WrongGeneration);
    }
    Ok(())
}

fn encode<const N: usize>(magic: &[u8; 4], version: u16, key: &[u8], fields: [u64; N]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES + 8 * N + DIGEST_BYTES);
    bytes.extend_from_slice(magic);
    bytes.extend_from_slice(&version.to_be_bytes());
    for field in fields {
        bytes.extend_from_slice(&field.to_be_bytes());
    }
    bytes.extend_from_slice(&checksum(key, &bytes));
    bytes
}

fn decode<const N: usize>(
    magic: &[u8; 4],
    version: u16,
    key: &[u8],
    bytes: &[u8],
) -> Result<[u64; N], TopicAccountingError> {
    let (data, digest) = bytes
        .split_last_chunk::<DIGEST_BYTES>()
        .ok_or(TopicAccountingError::CorruptRecord)?;
    if data.len() != HEADER_BYTES + 8 * N || data.get(..4) != Some(magic) {
        return Err(TopicAccountingError::CorruptRecord);
    }
    if data[4..6] != version.to_be_bytes() {
        return Err(TopicAccountingError::UnsupportedVersion);
    }
    if digest != &checksum(key, data) {
        return Err(TopicAccountingError::CorruptRecord);
    }
    Ok(std::array::from_fn(|index| {
        let start = HEADER_BYTES + index * 8;
        u64::from_be_bytes(
            data[start..start + 8]
                .try_into()
                .expect("fixed record length"),
        )
    }))
}

fn checksum(key: &[u8], data: &[u8]) -> [u8; DIGEST_BYTES] {
    let mut hash = Sha256::new();
    hash.update(DIGEST_SCOPE);
    hash.update(key);
    hash.update(data);
    hash.finalize().into()
}
