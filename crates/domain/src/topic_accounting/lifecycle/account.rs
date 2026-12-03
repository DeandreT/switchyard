use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use storage::{Mutation, StateStore, WriteBatch};

use crate::{
    DeliveryOrigin, EntityBindingKind, EntityPath, MessageRecord, MessageState, codec, keys,
    machine::decode_catalog_head, retained_accounting::encoded_row_bytes,
};

use super::{TopicLedgerError, TopicOwner, TopicUsage};
use crate::topic_accounting::{
    CHARGE_TAG, ChargeId, ChargeLocation, TopicAccountingError as Error, TopicCharge,
};

type Planned<'a> = BTreeMap<&'a [u8], Option<&'a [u8]>>;

/// Quantify only the exact rows in the existing plan and their bounded
/// companion keys. Empty/settled groups are not retained as ledger entries.
pub(super) fn stage(
    store: &impl StateStore,
    owner: &TopicOwner,
    usage: TopicUsage,
    initial: bool,
    retiring: bool,
    limit: Option<NonZeroU64>,
    batch: &mut WriteBatch,
) -> Result<TopicUsage, TopicLedgerError> {
    let mut effects: BTreeMap<ChargeId, Planned<'_>> = BTreeMap::new();
    for mutation in batch.mutations() {
        let (key, value) = match mutation {
            Mutation::Put { key, value } => (key.as_slice(), Some(value.as_slice())),
            Mutation::Delete { key } => (key.as_slice(), None),
        };
        if let Some(row) = owner.physical_charge_row(key, value.unwrap_or_default())? {
            effects.entry(row.id).or_default().insert(key, value);
        }
    }
    let mut removed = TopicUsage::default();
    let mut added = TopicUsage::default();
    let mut ledger = WriteBatch::default();
    for (id, final_rows) in effects {
        let (endpoint, child_generation) = endpoint(store, owner, &id, Some(retiring))?;
        let before = footprint(store, owner, &id, &endpoint, &final_rows, false)?;
        let after = footprint(store, owner, &id, &endpoint, &final_rows, true)?;
        if retiring && after.is_some() {
            return Err(Error::CorruptRecord.into());
        }
        let key = owner.charge_key(&id);
        let physical_before = store.get(&key)?;
        let recorded = physical_before
            .as_deref()
            .map(|raw| TopicCharge::decode(owner, &id, child_generation, raw))
            .transpose()?;
        if recorded.map(TopicCharge::bytes) != before {
            return Err(Error::CorruptRecord.into());
        }
        removed = add_charge(removed, before)?;
        added = add_charge(added, after)?;
        if after != before {
            if let Some(bytes) = after {
                let charge = TopicCharge::new(bytes, child_generation);
                ledger.push_put(key, charge.encode(owner, &id)?);
            } else {
                ledger.push_delete(key);
            }
        }
    }
    let updated = usage.checked_replace(removed, added)?;
    if let Some(limit) = limit
        && updated.bytes() > limit.get()
    {
        return Err(TopicLedgerError::QuotaExceeded {
            limit_bytes: limit.get(),
            required_bytes: updated.bytes(),
        });
    }
    for mutation in ledger.into_mutations() {
        match mutation {
            Mutation::Put { key, value } => batch.push_put(key, value),
            Mutation::Delete { key } => batch.push_delete(key),
        }
    }
    if initial || updated != usage {
        batch.push_put(owner.usage_key(), updated.encode_profile(owner, limit));
    }
    Ok(updated)
}

/// Verify every persisted charge against all of its actual physical records.
/// Every primary and index is placed in one group before checking either
/// direction; a duplicate, omitted, foreign or leftover ledger row refuses.
pub(super) fn validate_image(
    store: &impl StateStore,
    owner: &TopicOwner,
    usage: TopicUsage,
    rows: &[(storage::Key, storage::Value)],
) -> Result<(), TopicLedgerError> {
    let mut groups: BTreeMap<ChargeId, Planned<'_>> = BTreeMap::new();
    let mut charges = BTreeMap::new();
    for (key, value) in rows {
        if key.first() == Some(&CHARGE_TAG) {
            charges.insert(owner.parse_charge_key(key)?, value);
        } else if let Some(row) = owner.physical_charge_row(key, value)? {
            groups.entry(row.id).or_default().insert(key, Some(value));
        }
    }
    let mut actual = TopicUsage::default();
    for (id, physical) in groups {
        let (path, generation) = endpoint(store, owner, &id, None)?;
        let bytes =
            footprint(store, owner, &id, &path, &physical, true)?.ok_or(Error::CorruptRecord)?;
        let raw = charges.remove(&id).ok_or(Error::CorruptRecord)?;
        if TopicCharge::decode(owner, &id, generation, raw)?.bytes() != bytes {
            return Err(Error::CorruptRecord.into());
        }
        actual = add_charge(actual, Some(bytes))?;
    }
    if !charges.is_empty() || actual != usage {
        return Err(Error::CorruptRecord.into());
    }
    Ok(())
}

pub(super) fn ensure_no_charges(
    store: &impl StateStore,
    owner: &TopicOwner,
    location: &ChargeLocation,
    batch: &WriteBatch,
) -> Result<(), TopicLedgerError> {
    let removed: BTreeSet<_> = batch
        .mutations()
        .iter()
        .filter_map(|mutation| match mutation {
            Mutation::Delete { key } if key.first() == Some(&CHARGE_TAG) => Some(key.as_slice()),
            _ => None,
        })
        .collect();
    let prefixes = match location {
        ChargeLocation::Scheduled => vec![owner.charge_prefix()],
        ChargeLocation::Subscription(child) | ChargeLocation::DeadLetter(child) => vec![
            owner.charge_location_prefix(&ChargeLocation::Subscription(child.clone())),
            owner.charge_location_prefix(&ChargeLocation::DeadLetter(child.clone())),
        ],
    };
    for prefix in prefixes {
        if store
            .scan_keys(&prefix, removed.len() + 1)?
            .iter()
            .any(|key| !removed.contains(key.as_slice()))
        {
            return Err(Error::CorruptRecord.into());
        }
    }
    Ok(())
}

fn add_charge(total: TopicUsage, bytes: Option<NonZeroU64>) -> Result<TopicUsage, Error> {
    let Some(bytes) = bytes else { return Ok(total) };
    total.checked_replace(TopicUsage::default(), TopicUsage::new(bytes.get(), 1)?)
}

fn endpoint(
    store: &impl StateStore,
    owner: &TopicOwner,
    id: &ChargeId,
    retiring: Option<bool>,
) -> Result<(EntityPath, Option<NonZeroU64>), TopicLedgerError> {
    let (child, shadow) = match id.location() {
        ChargeLocation::Scheduled => return Ok((owner.topic.clone(), None)),
        ChargeLocation::Subscription(child) => (child, false),
        ChargeLocation::DeadLetter(child) => (child, true),
    };
    let backing = owner
        .topic
        .subscription(child)
        .map_err(|_| Error::InvalidIdentity)?;
    let head = store
        .get(&keys::entity_metadata(&owner.namespace, &backing))?
        .ok_or(Error::CorruptRecord)?;
    let (kind, generation, retired) = decode_catalog_head(&head)?;
    if kind != EntityBindingKind::Subscription
        || retiring.is_some_and(|expected| retired != expected)
    {
        return Err(Error::CorruptRecord.into());
    }
    let generation = NonZeroU64::new(generation).ok_or(Error::CorruptRecord)?;
    let endpoint = if shadow {
        backing
            .dead_letter_queue()
            .map_err(|_| Error::InvalidIdentity)?
    } else {
        backing
    };
    Ok((endpoint, Some(generation)))
}

impl TopicOwner {
    /// Keep each charged primary and its indexes in one bounded cleanup
    /// page. A scanned index without a selected primary is an orphan.
    pub(crate) fn retirement_indexes(
        &self,
        store: &impl StateStore,
        key: &[u8],
    ) -> Result<Vec<Vec<u8>>, TopicLedgerError> {
        let Some(row) = self.physical_charge_row(key, &[])? else {
            return Ok(Vec::new());
        };
        let Some(keys::StateKey::Message(_, endpoint, _)) = keys::state_parts(key) else {
            return Err(Error::CorruptRecord.into());
        };
        let raw = store.get(key)?.ok_or(Error::CorruptRecord)?;
        let record = canonical_message(&row.id, &raw)?;
        Ok(companions(self, &row.id, &endpoint, &record)?)
    }

    /// The planner may derive a correct companion key from the primary even
    /// when it selected a different, corrupt index. Compare the row it used.
    pub(crate) fn validate_selected_index(
        &self,
        endpoint: &EntityPath,
        key: &[u8],
        value: &[u8],
        record: &MessageRecord,
    ) -> Result<(), Error> {
        let row = self
            .physical_charge_row(key, value)?
            .ok_or(Error::InvalidIdentity)?;
        if row.id.sequence() != record.sequence
            || !companions(self, &row.id, endpoint, record)?
                .iter()
                .any(|expected| expected.as_slice() == key)
        {
            return Err(Error::CorruptRecord);
        }
        Ok(())
    }
}

fn canonical_message(id: &ChargeId, raw: &[u8]) -> Result<MessageRecord, Error> {
    let record = codec::message::decode(raw).map_err(|_| Error::CorruptRecord)?;
    if codec::message::encode(&record).map_err(|_| Error::CorruptRecord)? != raw
        || record.sequence != id.sequence()
    {
        return Err(Error::CorruptRecord);
    }
    Ok(record)
}

fn footprint(
    store: &impl StateStore,
    owner: &TopicOwner,
    id: &ChargeId,
    endpoint: &EntityPath,
    rows: &Planned<'_>,
    after: bool,
) -> Result<Option<NonZeroU64>, TopicLedgerError> {
    let get = |key: &[u8]| -> Result<Option<Cow<'_, [u8]>>, TopicLedgerError> {
        if after && let Some(&value) = rows.get(key) {
            return Ok(value.map(Cow::Borrowed));
        }
        Ok(store.get(key)?.map(Cow::Owned))
    };
    let primary = keys::message(&owner.namespace, endpoint, id.sequence());
    let raw = get(&primary)?;
    let mut keys = Vec::new();
    let mut charge = 0u64;
    if let Some(raw) = raw {
        let message = canonical_message(id, &raw)?;
        keys = companions(owner, id, endpoint, &message)?;
        charge = encoded_row_bytes(&primary, &raw).map_err(|_| Error::Arithmetic)?;
        for key in &keys {
            if !get(key)?.is_some_and(|value| value.is_empty()) {
                return Err(Error::CorruptRecord.into());
            }
            charge = charge
                .checked_add(encoded_row_bytes(key, &[]).map_err(|_| Error::Arithmetic)?)
                .ok_or(Error::Arithmetic)?;
        }
    }
    for &key in rows.keys() {
        if key != primary.as_slice()
            && !keys.iter().any(|expected| expected.as_slice() == key)
            && get(key)?.is_some()
        {
            return Err(Error::CorruptRecord.into());
        }
    }
    Ok(NonZeroU64::new(charge))
}

fn companions(
    owner: &TopicOwner,
    id: &ChargeId,
    endpoint: &EntityPath,
    message: &MessageRecord,
) -> Result<Vec<Vec<u8>>, Error> {
    let scheduled = matches!(message.state, MessageState::Scheduled);
    let dead_letter = message.dead_letter.is_some();
    let valid = match id.location() {
        ChargeLocation::Scheduled => scheduled && !dead_letter,
        ChargeLocation::Subscription(_) => !scheduled && !dead_letter,
        ChargeLocation::DeadLetter(_) => !scheduled && dead_letter && message.expires_at.is_none(),
    };
    if !valid {
        return Err(Error::CorruptRecord);
    }
    let n = &owner.namespace;
    let s = id.sequence();
    match &message.state {
        MessageState::Scheduled => Ok(vec![keys::scheduled(
            n,
            endpoint,
            message.scheduled_enqueue_at.ok_or(Error::CorruptRecord)?,
            s,
        )]),
        MessageState::Ready => {
            let ready = match &message.session_id {
                Some(session) => keys::session_ready(n, endpoint, session, s),
                None => keys::ready(n, endpoint, s),
            };
            let mut rows = vec![ready];
            if let Some(expiry) = message.expires_at {
                rows.push(keys::expiry(n, endpoint, expiry, s));
            }
            Ok(rows)
        }
        MessageState::Locked {
            locked_until,
            origin,
            ..
        }
        | MessageState::SessionLocked {
            check_at: locked_until,
            origin,
            ..
        } if *origin != DeliveryOrigin::Scheduled => {
            Ok(vec![keys::lock(n, endpoint, *locked_until, s)])
        }
        MessageState::Deferred => Ok(vec![keys::deferred(n, endpoint, s)]),
        _ => Err(Error::CorruptRecord),
    }
}
