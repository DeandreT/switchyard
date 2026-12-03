//! No-write proof of the retained format-5 image before resuming custody.

use std::{collections::BTreeSet, num::NonZeroU64, path::Path, sync::Arc};

use storage::{
    Key, Mutation, StateStore, StorageError, StoreSnapshot, TopicChargeFjallStore,
    TopicChargeFjallWriter, Value, WriteBatch,
};

use crate::{
    BrokerError, EntityBindingKind, EntityPath, LockToken, MessageState, NamespaceName,
    QueueCounters, SessionRecord, StateMachine, Timestamp, codec, keys,
    machine::decode_catalog_head,
    snapshot_validation::validate_complete_state,
    topic_accounting::{CHARGE_TAG, TopicAccountingError as Error, USAGE_TAG},
};

use super::{ChargeLocation, TopicLedgerError, TopicOwner, TopicUsage, account};

pub(super) fn reopen_fjall(
    directory: &Path,
    owner: TopicOwner,
) -> Result<(ResumedFjall, RecoveredOwner), TopicLedgerError> {
    // Pinned Fjall's recover opens an existing directory without creating it.
    // Keep its exclusive native handle private through validation and commit.
    let database = fjall::Database::recover(fjall::Database::builder(directory).into_config())
        .map_err(|error| StorageError::Backend {
            operation: "recover an existing topic ledger",
            detail: error.to_string(),
        })?;
    let view = TopicChargeFjallStore::inspect_owned_native(database.clone(), directory)?;
    let owner = validate(view.snapshot()?, owner)?;
    // Exact inventory was checked above and the same database lock is held.
    let records = database
        .keyspace("records", fjall::KeyspaceCreateOptions::default)
        .map_err(|error| StorageError::Backend {
            operation: "read recovered topic record keyspace",
            detail: error.to_string(),
        })?;
    Ok((
        ResumedFjall {
            view,
            database,
            records,
        },
        owner,
    ))
}

/// Only `reopen_fjall` constructs this, after the verification above. Neither
/// the inspector nor any public storage API can issue this write capability.
pub(super) struct ResumedFjall {
    view: TopicChargeFjallStore,
    database: fjall::Database,
    records: fjall::Keyspace,
}

impl ResumedFjall {
    pub(super) fn view(&self) -> &TopicChargeFjallStore {
        &self.view
    }

    pub(super) fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        TopicChargeFjallWriter::check_accounting_batch(&batch)?;
        let mut durable = self
            .database
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        for mutation in batch.into_mutations() {
            match mutation {
                Mutation::Put { key, value } => durable.insert(&self.records, key, value),
                Mutation::Delete { key } => durable.remove(&self.records, key),
            }
        }
        durable.commit().map_err(|error| StorageError::Backend {
            operation: "commit resumed topic ledger batch",
            detail: error.to_string(),
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct RecoveredOwner {
    pub(super) owner: TopicOwner,
    pub(super) limit: Option<NonZeroU64>,
}

pub(super) fn validate(
    snapshot: StoreSnapshot,
    mut owner: TopicOwner,
) -> Result<RecoveredOwner, TopicLedgerError> {
    let image = Image(Arc::new(snapshot));
    let rows = image.0.entries();
    let key = keys::entity_metadata(&owner.namespace, &owner.topic);
    let head = image.row(&key).ok_or(BrokerError::TopicNotFound)?;
    let (kind, generation, _) = decode_catalog_head(head)?;
    if kind != EntityBindingKind::Topic {
        return Err(Error::InvalidIdentity.into());
    }
    owner.generation = NonZeroU64::new(generation).ok_or(Error::WrongGeneration)?;
    let (usage, limit) = TopicUsage::decode_profile(
        &owner,
        image
            .row(&owner.usage_key())
            .ok_or(TopicLedgerError::MissingUsage)?,
    )?;
    let clock = canonical::<Timestamp>(image.row(&keys::clock()).ok_or(Error::CorruptRecord)?)?;

    let mut jobs = BTreeSet::new();
    for (key, _) in rows {
        if key.first() == Some(&keys::TAG_ENTITY_RETIREMENT) {
            let (n, path) = keys::retirement_key_parts(key).ok_or(Error::InvalidIdentity)?;
            if matches!(scope(&owner, &n, &path)?, ChargeLocation::DeadLetter(_)) {
                return Err(Error::InvalidIdentity.into());
            }
            jobs.insert(path);
        }
    }
    let pending = StateMachine::new(image.clone()).pending_topic_retirements(
        &owner.namespace,
        &owner.topic,
        &jobs,
    )?;
    let mut excluded = BTreeSet::new();
    for (index, (key, value)) in rows.iter().enumerate() {
        if !validate_row(&image, &owner, key, value, clock, &pending)? {
            excluded.insert(index);
        }
    }
    account::validate_image(&image, &owner, usage, rows)?;

    // Move original live rows into the normal validator without copying any
    // message payload. Hidden rows have no live catalog profile; they were
    // checked against the pending job and physical charge graph above.
    let snapshot = Arc::into_inner(image.0).ok_or(Error::CorruptRecord)?;
    let mut live = snapshot.into_entries();
    let mut index = 0;
    live.retain(|_| {
        let keep = !excluded.contains(&index);
        index += 1;
        keep
    });
    validate_complete_state(&live)?;
    Ok(RecoveredOwner { owner, limit })
}

fn validate_row(
    image: &Image,
    owner: &TopicOwner,
    key: &[u8],
    value: &[u8],
    clock: Timestamp,
    pending: &BTreeSet<EntityPath>,
) -> Result<bool, TopicLedgerError> {
    let tag = *key.first().ok_or(Error::InvalidIdentity)?;
    match tag {
        0x00 => Ok(true),
        0x01 | 0x02 | 0x0E | 0x11 => {
            let (n, path) = keys::catalog_entity_parts(key).ok_or(Error::InvalidIdentity)?;
            let location = scope(owner, &n, &path)?;
            let valid = match tag {
                0x01 => location != ChargeLocation::Scheduled,
                0x0E => location == ChargeLocation::Scheduled,
                0x11 => !matches!(location, ChargeLocation::DeadLetter(_)),
                _ => true,
            };
            if !valid {
                return Err(Error::InvalidIdentity.into());
            }
            Ok(true)
        }
        0x0F => {
            let (n, parent, _) =
                keys::catalog_subscription_parts(key).ok_or(Error::InvalidIdentity)?;
            if scope(owner, &n, &parent)? != ChargeLocation::Scheduled {
                return Err(Error::InvalidIdentity.into());
            }
            Ok(true)
        }
        0x10 => {
            let (n, path, name) = keys::catalog_rule_parts(key).ok_or(Error::InvalidIdentity)?;
            if !matches!(scope(owner, &n, &path)?, ChargeLocation::Subscription(_)) {
                return Err(Error::InvalidIdentity.into());
            }
            if !pending.contains(&path) {
                return Ok(true);
            }
            let rule = codec::rule::decode_canonical(value).map_err(|_| Error::CorruptRecord)?;
            let filter = rule
                .filter
                .canonicalized()
                .map_err(|_| Error::CorruptRecord)?;
            if rule.name.as_str() != name.as_str()
                || rule.created_at > clock
                || filter != rule.filter
                || rule.action.is_some_and(|action| action.compile().is_err())
            {
                return Err(Error::CorruptRecord.into());
            }
            Ok(false)
        }
        0x03..=0x0D => {
            let state = keys::state_parts(key).ok_or(Error::InvalidIdentity)?;
            let (n, path) = state.scope();
            let location = scope(owner, n, path)?;
            let backing = match &location {
                ChargeLocation::DeadLetter(child) => owner
                    .topic
                    .subscription(child)
                    .map_err(|_| Error::InvalidIdentity)?,
                _ => path.clone(),
            };
            if !pending.contains(&backing) {
                return Ok(true);
            }
            let source = image.row(&keys::queue_counters(n, &owner.topic));
            let local = image.row(&keys::queue_counters(n, path));
            if keys::missing_retirement_frontier(key, source.is_some(), local.is_some()) {
                return Err(Error::CorruptRecord.into());
            }
            // An interrupted ordinary cleanup can have removed uncharged
            // session/duplicate primaries before their indexes. Their row
            // formats must still be canonical; charged graphs remain whole.
            match &state {
                keys::StateKey::Message(_, _, sequence) => {
                    let counters: QueueCounters = canonical(source.ok_or(Error::CorruptRecord)?)?;
                    if sequence.as_u64() >= counters.next_sequence {
                        return Err(Error::CorruptRecord.into());
                    }
                }
                keys::StateKey::Lock(_, _, _, sequence) => {
                    let primary = keys::message(n, path, *sequence);
                    let raw = image.row(&primary).ok_or(Error::CorruptRecord)?;
                    let record = codec::message::decode(raw).map_err(|_| Error::CorruptRecord)?;
                    let (MessageState::Locked { token, .. }
                    | MessageState::SessionLocked { token, .. }) = record.state
                    else {
                        return Err(Error::CorruptRecord.into());
                    };
                    require_local_token(local, token)?;
                }
                keys::StateKey::Session(_, _, session_id) => {
                    let session = canonical::<SessionRecord>(value)?;
                    if !matches!(location, ChargeLocation::Subscription(_)) {
                        return Err(Error::CorruptRecord.into());
                    }
                    if let Some(lock) = session.lock {
                        require_local_token(local, lock.token)?;
                        let key = keys::session_lock(n, path, lock.locked_until, session_id);
                        require_empty_index(image, &key)?;
                    }
                }
                keys::StateKey::DuplicateId(_, _, id) if location == ChargeLocation::Scheduled => {
                    let expires_at = canonical::<Timestamp>(value)?;
                    let key = keys::duplicate_expiry(n, path, expires_at, id);
                    require_empty_index(image, &key)?;
                }
                keys::StateKey::SessionLock(..)
                    if matches!(location, ChargeLocation::Subscription(_)) && value.is_empty() => {}
                keys::StateKey::DuplicateExpiry(..)
                    if location == ChargeLocation::Scheduled && value.is_empty() => {}
                keys::StateKey::SessionLock(..)
                | keys::StateKey::DuplicateId(..)
                | keys::StateKey::DuplicateExpiry(..) => {
                    return Err(Error::CorruptRecord.into());
                }
                _ => {}
            }
            Ok(false)
        }
        keys::TAG_ENTITY_RETIREMENT | CHARGE_TAG => Ok(false),
        USAGE_TAG if key == owner.usage_key() => Ok(false),
        _ => Err(Error::InvalidIdentity.into()),
    }
}

fn require_local_token(raw: Option<&[u8]>, token: LockToken) -> Result<(), Error> {
    let counters: QueueCounters = canonical(raw.ok_or(Error::CorruptRecord)?)?;
    if token.as_u64() == 0 || token.as_u64() >= counters.next_lock_token {
        return Err(Error::CorruptRecord);
    }
    Ok(())
}

fn require_empty_index(image: &Image, key: &[u8]) -> Result<(), Error> {
    if !image.row(key).is_some_and(<[u8]>::is_empty) {
        return Err(Error::CorruptRecord);
    }
    Ok(())
}

fn scope(
    owner: &TopicOwner,
    namespace: &NamespaceName,
    path: &EntityPath,
) -> Result<ChargeLocation, Error> {
    if namespace != &owner.namespace {
        return Err(Error::InvalidIdentity);
    }
    owner.location(path)?.ok_or(Error::InvalidIdentity)
}

fn canonical<T>(bytes: &[u8]) -> Result<T, Error>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let value = codec::decode(bytes).map_err(|_| Error::CorruptRecord)?;
    if codec::encode(&value).map_err(|_| Error::CorruptRecord)? != bytes {
        return Err(Error::CorruptRecord);
    }
    Ok(value)
}

#[derive(Clone)]
struct Image(Arc<StoreSnapshot>);

impl Image {
    fn row(&self, key: &[u8]) -> Option<&[u8]> {
        let entries = self.0.entries();
        let index = entries
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()?;
        Some(&entries[index].1)
    }

    fn range<'a>(
        &'a self,
        prefix: &'a [u8],
        start: &[u8],
        limit: usize,
    ) -> impl Iterator<Item = &'a (Key, Value)> {
        let entries = self.0.entries();
        let start = entries.partition_point(|(key, _)| key.as_slice() < start.max(prefix));
        entries[start..]
            .iter()
            .take_while(move |(key, _)| key.starts_with(prefix))
            .take(limit)
    }
}

impl StateStore for Image {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        Ok(self.row(key).map(<[u8]>::to_vec))
    }

    fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        Ok(self
            .range(prefix, prefix, limit)
            .map(|(key, _)| key.clone())
            .collect())
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        Ok(self.range(prefix, start, limit).cloned().collect())
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Ok((*self.0).clone())
    }

    fn apply(&self, _: WriteBatch) -> Result<(), StorageError> {
        Err(StorageError::Backend {
            operation: "apply",
            detail: "topic accounting recovery image is read-only".into(),
        })
    }
}
