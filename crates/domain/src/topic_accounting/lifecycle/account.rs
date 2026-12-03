use std::{borrow::Cow, collections::BTreeMap, num::NonZeroU64};

use storage::{Mutation, StateStore, WriteBatch};

use crate::{
    DeliveryOrigin, EntityBindingKind, EntityPath, MessageRecord, MessageState, codec, keys,
    machine::decode_catalog_owner, retained_accounting::encoded_row_bytes,
};

use super::{TopicLedgerError, TopicOwner, TopicUsage};
use crate::topic_accounting::{
    ChargeId, ChargeLocation, TopicAccountingError as Error, TopicCharge,
};

type Planned<'a> = BTreeMap<&'a [u8], Option<&'a [u8]>>;

/// Quantify only the exact rows in the existing plan and their bounded
/// companion keys. Empty/settled groups are not retained as ledger entries.
pub(super) fn stage(
    store: &impl StateStore,
    owner: &TopicOwner,
    usage: TopicUsage,
    initial: bool,
    batch: &mut WriteBatch,
) -> Result<(), TopicLedgerError> {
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
        let (endpoint, child_generation) = endpoint(store, owner, &id)?;
        let before = footprint(store, owner, &id, &endpoint, &final_rows, false)?;
        let after = footprint(store, owner, &id, &endpoint, &final_rows, true)?;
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
    for mutation in ledger.into_mutations() {
        match mutation {
            Mutation::Put { key, value } => batch.push_put(key, value),
            Mutation::Delete { key } => batch.push_delete(key),
        }
    }
    if initial || updated != usage {
        batch.push_put(owner.usage_key(), updated.encode(owner));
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
    let generation = decode_catalog_owner(&head, EntityBindingKind::Subscription)?;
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

/// The ordinary planner may materialize a correct companion key from the
/// primary even when it encountered a different, corrupt index. Check the
/// scanned row itself before letting it choose any expiry or delivery.
pub(super) fn validate_scanned_index(
    store: &impl StateStore,
    owner: &TopicOwner,
    key: &[u8],
    value: &[u8],
) -> Result<(), TopicLedgerError> {
    if !matches!(key.first(), Some(0x04..=0x07 | 0x09 | 0x0B)) {
        return Ok(());
    }
    let row = owner
        .physical_charge_row(key, value)?
        .ok_or(Error::InvalidIdentity)?;
    let (_, path) = keys::entity_scope_parts(key).ok_or(Error::InvalidIdentity)?;
    let endpoint = EntityPath::from_internal(path).map_err(|_| Error::InvalidIdentity)?;
    let primary = keys::message(&owner.namespace, &endpoint, row.id.sequence());
    let raw = store.get(&primary)?.ok_or(Error::CorruptRecord)?;
    let record = canonical_message(&row.id, &raw)?;
    if !companions(owner, &row.id, &endpoint, &record)?
        .iter()
        .any(|expected| expected.as_slice() == key)
    {
        return Err(Error::CorruptRecord.into());
    }
    Ok(())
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
        } if *origin != DeliveryOrigin::Scheduled => {
            Ok(vec![keys::lock(n, endpoint, *locked_until, s)])
        }
        MessageState::Deferred => Ok(vec![keys::deferred(n, endpoint, s)]),
        _ => Err(Error::CorruptRecord),
    }
}
