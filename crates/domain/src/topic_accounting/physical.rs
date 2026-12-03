//! Associate exactly one stored message or index row with its charge owner.

use crate::{
    DEAD_LETTER_QUEUE_SUFFIX, EntityPath, SubscriptionName,
    identifier::SUBSCRIPTION_PATH_SEGMENT,
    keys::{self, StateKey},
    retained_accounting::encoded_row_bytes,
};

use super::{ChargeId, ChargeLocation, TopicAccountingError, TopicOwner};

/// One physical row's contribution. This does not establish that its primary
/// message or other companions exist; the writer verifies the complete group.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PhysicalChargeRow {
    pub id: ChargeId,
    pub bytes: u64,
}

impl TopicOwner {
    /// Measure the stored key and value, including the actual index key and any
    /// action overlay already present in a message value. Session grant/state,
    /// duplicate history, catalog, counters and the ledger itself are excluded.
    /// An exact sibling path never becomes a charge for this topic.
    pub fn physical_charge_row(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<PhysicalChargeRow>, TopicAccountingError> {
        if !matches!(key.first(), Some(0x03..=0x07 | 0x09 | 0x0B)) {
            return Ok(None);
        }
        use StateKey as K;
        use TopicAccountingError as Error;
        let state = keys::state_parts(key).ok_or(Error::InvalidIdentity)?;
        let (namespace, endpoint) = state.scope();
        if namespace != &self.namespace {
            return Ok(None);
        }
        let Some(location) = self.location(endpoint)? else {
            return Ok(None);
        };
        if location == ChargeLocation::Scheduled {
            if !matches!(state, K::Message(..) | K::Scheduled(..)) {
                return Err(Error::CorruptRecord);
            }
        } else if matches!(state, K::Scheduled(..)) {
            return Err(Error::CorruptRecord);
        }
        let sequence = keys::trailing_sequence(key).ok_or(Error::InvalidIdentity)?;
        if !matches!(state, K::Message(..)) && !value.is_empty() {
            return Err(Error::CorruptRecord);
        }
        Ok(Some(PhysicalChargeRow {
            id: ChargeId::new(location, sequence)?,
            bytes: encoded_row_bytes(key, value).map_err(|_| Error::Arithmetic)?,
        }))
    }

    pub(super) fn location(
        &self,
        endpoint: &EntityPath,
    ) -> Result<Option<ChargeLocation>, TopicAccountingError> {
        use TopicAccountingError as Error;
        if endpoint == &self.topic {
            Ok(Some(ChargeLocation::Scheduled))
        } else {
            let path = endpoint.as_str();
            let (backing, is_shadow) = path
                .strip_suffix(DEAD_LETTER_QUEUE_SUFFIX)
                .map_or((path, false), |backing| (backing, true));
            let Some((topic, child)) = backing.split_once(SUBSCRIPTION_PATH_SEGMENT) else {
                return Ok(None);
            };
            if topic != self.topic.as_str() {
                return Ok(None);
            }
            let child = SubscriptionName::new(child).map_err(|_| Error::InvalidIdentity)?;
            let backing = self
                .topic
                .subscription(&child)
                .map_err(|_| Error::InvalidIdentity)?;
            let expected = if is_shadow {
                backing
                    .dead_letter_queue()
                    .map_err(|_| Error::InvalidIdentity)?
            } else {
                backing
            };
            if endpoint != &expected {
                return Err(Error::CorruptRecord);
            }
            Ok(Some(if is_shadow {
                ChargeLocation::DeadLetter(child)
            } else {
                ChargeLocation::Subscription(child)
            }))
        }
    }
}
