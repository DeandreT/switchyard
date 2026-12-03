use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use storage::{
    ConsensusBackend, Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch,
    encryption::{Entity, EntityKind, Error, FixtureStore, Record, Scope},
};

use crate::{
    EntityPath, MessageState, NamespaceName, SessionId, SessionRecord, Timestamp, codec, keys,
};

use super::codec::{CHECK, Family, IndexScope, IndexSecret};

pub(super) const F0: &[u8] = b"\xf0switchyard/journal\0";
pub(super) const F1: &[u8] = b"\xf1switchyard/replay\0";
pub(super) const F2: &[u8] = b"\xf2switchyard/consensus\0";

pub(super) struct Authority {
    pub namespace: NamespaceName,
    pub entity: EntityPath,
    dlq: EntityPath,
    secret: Arc<IndexSecret>,
    composed: bool,
}

impl Authority {
    pub fn new(
        namespace: NamespaceName,
        entity: EntityPath,
        secret: Arc<IndexSecret>,
    ) -> Result<Self, Error> {
        let dlq = entity.dead_letter_queue().map_err(|_| Error::Address)?;
        Ok(Self {
            namespace,
            entity,
            dlq,
            secret,
            composed: false,
        })
    }

    pub fn scope(&self, store_id: [u8; 32]) -> Result<Scope, Error> {
        let scope = Scope::new(self.namespace.as_str().into(), store_id)?;
        Ok(if self.composed {
            scope.with_protected_application()
        } else {
            scope.with_protected_indexes()
        })
    }

    pub fn with_local_logs(mut self) -> Self {
        self.composed = true;
        self
    }

    pub fn confirmation(&self) -> Value {
        self.secret.confirmation(&self.namespace, &self.entity)
    }

    pub fn peer_index_epoch(&self, group: &[u8; 32]) -> [u8; 32] {
        self.secret
            .mac(3, &self.namespace, &self.entity, group)
            .as_ref()
            .try_into()
            .expect("HMAC-SHA-256 has a fixed 32-byte tag")
    }

    pub fn verify_epoch(&self, store: &FixtureStore) -> Result<(), Error> {
        if store.read(Record::Owner, CHECK)?.as_deref() != Some(self.confirmation().as_slice()) {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    pub fn verify_index_image(&self, store: &FixtureStore) -> Result<(), Error> {
        self.inspect_index_image(store, |_, _| {})
    }

    pub fn inspect_index_image(
        &self,
        store: &FixtureStore,
        mut inspect: impl FnMut(Key, Value),
    ) -> Result<(), Error> {
        self.verify_epoch(store)?;
        for physical in store.scan_keys(b"", 4096)? {
            let (key, value) = self.checked_row(store, &physical)?.ok_or(Error::Corrupt)?;
            self.validate_companion(store, &key, &value)?;
            inspect(key, value);
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn verify_before_restore(&self, store: &FixtureStore) -> Result<(), Error> {
        let logical = storage::MemoryStore::default();
        let mut rows = WriteBatch::default();
        self.inspect_index_image(store, |key, value| rows.push_put(key, value))?;
        logical.apply(rows)?;
        crate::IndexedWriter::open(logical).map_err(|_| Error::Corrupt)?;
        Ok(())
    }

    pub fn address(&self, key: &[u8]) -> Result<Record<'_>, Error> {
        if key == keys::clock() {
            return Ok(Record::Clock);
        }
        if key == CHECK || key == keys::entity_metadata(&self.namespace, &self.entity) {
            return Ok(Record::Owner);
        }
        if matches!(key.strip_prefix(F1), Some([0 | 1])) {
            return Ok(Record::Checkpoint);
        }
        if self.composed {
            for (prefix, record) in [(F0, Record::Journal), (F2, Record::Consensus)] {
                if let Some(suffix) = key.strip_prefix(prefix) {
                    return match suffix {
                        [0 | 1] => Ok(record),
                        [2, index @ ..] if index.len() == 8 => Ok(record),
                        _ => Err(Error::Address),
                    };
                }
            }
        }
        if !matches!(key.first(), Some(1..=13)) {
            return Err(Error::Address);
        }
        let (namespace, target) = keys::entity_scope_parts(key).ok_or(Error::Address)?;
        if namespace != self.namespace.as_str() {
            return Err(Error::Address);
        }
        let target = if target == self.entity.as_str() {
            &self.entity
        } else if target == self.dlq.as_str() && Family::from_key(key).is_none() {
            &self.dlq
        } else {
            return Err(Error::Address);
        };
        Ok(Record::Entity(Entity {
            target: target.as_str(),
            owner: self.entity.as_str(),
            kind: EntityKind::Queue,
            generation: 1,
        }))
    }

    fn index_scope(&self) -> IndexScope<'_> {
        IndexScope {
            namespace: &self.namespace,
            entity: &self.entity,
            secret: &self.secret,
        }
    }

    fn family_prefix(&self, tag: u8) -> Key {
        let mut key = keys::queue_config(&self.namespace, &self.entity);
        key[0] = tag;
        key
    }

    fn physical_key(&self, logical: &[u8]) -> Result<Key, Error> {
        let Some(family) = Family::from_key(logical) else {
            return Ok(logical.to_vec());
        };
        let base = self.family_prefix(logical[0]);
        let Some(suffix) = logical.strip_prefix(base.as_slice()) else {
            // Tag-only existence probes are used on indexed initialization.
            return if logical == &base[..1] {
                Ok(logical.to_vec())
            } else {
                Err(Error::Address)
            };
        };
        if suffix.is_empty() {
            return Ok(logical.to_vec());
        }
        let parts = family.logical_parts(suffix)?;
        Ok(family.physical(&self.index_scope(), &base, parts))
    }

    fn checked_row(
        &self,
        store: &FixtureStore,
        physical: &[u8],
    ) -> Result<Option<(Key, Value)>, Error> {
        let record = match self.address(physical) {
            Ok(record) => record,
            Err(_) if store.ciphertext(physical)?.is_none() => return Ok(None),
            Err(error) => return Err(error),
        };
        let Some(value) = store.read(record, physical)? else {
            return Ok(None);
        };
        Ok(Some(self.decode_row(physical, value)?))
    }

    fn decode_row(&self, physical: &[u8], value: Value) -> Result<(Key, Value), Error> {
        let Some(family) = Family::from_key(physical) else {
            return Ok((physical.to_vec(), value));
        };
        let base = self.family_prefix(physical[0]);
        let (logical, body) = family.unpack(&self.index_scope(), &base, physical, &value)?;
        Ok((logical, body.to_vec()))
    }

    fn exact_unjoined(&self, store: &FixtureStore, logical: &[u8]) -> Result<Option<Value>, Error> {
        let physical = self.physical_key(logical)?;
        match self.checked_row(store, &physical)? {
            Some((actual, body)) if actual == logical => Ok(Some(body)),
            Some(_) => Err(Error::Corrupt),
            None => Ok(None),
        }
    }

    fn validate_companion(
        &self,
        store: &FixtureStore,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Error> {
        let Some(family) = Family::from_key(key) else {
            return Ok(());
        };
        let base = self.family_prefix(key[0]);
        let parts =
            family.logical_parts(key.strip_prefix(base.as_slice()).ok_or(Error::Corrupt)?)?;
        let id = std::str::from_utf8(parts.id).map_err(|_| Error::Corrupt)?;
        let ns = &self.namespace;
        let entity = &self.entity;
        match family {
            Family::Ready => {
                let sequence = keys::trailing_sequence(key).ok_or(Error::Corrupt)?;
                let raw = self
                    .exact_unjoined(store, &keys::message(ns, entity, sequence))?
                    .ok_or(Error::Corrupt)?;
                let primary = codec::message::decode(&raw).map_err(|_| Error::Corrupt)?;
                if !value.is_empty()
                    || primary.sequence != sequence
                    || primary.state != MessageState::Ready
                    || primary.session_id.as_ref().map(SessionId::as_str) != Some(id)
                {
                    return Err(Error::Corrupt);
                }
            }
            Family::Session => {
                let session = SessionId::new(id).map_err(|_| Error::Corrupt)?;
                let primary: SessionRecord = codec::decode(value).map_err(|_| Error::Corrupt)?;
                if let Some(lock) = primary.lock {
                    let marker = keys::session_lock(ns, entity, lock.locked_until, &session);
                    if self.exact_unjoined(store, &marker)?.as_deref() != Some(&[]) {
                        return Err(Error::Corrupt);
                    }
                }
            }
            Family::Lock => {
                let session = SessionId::new(id).map_err(|_| Error::Corrupt)?;
                let raw = self
                    .exact_unjoined(store, &keys::session(ns, entity, &session))?
                    .ok_or(Error::Corrupt)?;
                let primary: SessionRecord = codec::decode(&raw).map_err(|_| Error::Corrupt)?;
                let deadline = primary.lock.ok_or(Error::Corrupt)?.locked_until;
                if !value.is_empty() || keys::session_lock(ns, entity, deadline, &session) != key {
                    return Err(Error::Corrupt);
                }
            }
            Family::Duplicate => {
                let deadline: Timestamp = codec::decode(value).map_err(|_| Error::Corrupt)?;
                let marker = keys::duplicate_expiry(ns, entity, deadline, id);
                if self.exact_unjoined(store, &marker)?.as_deref() != Some(&[]) {
                    return Err(Error::Corrupt);
                }
            }
            Family::Expiry => {
                let lookup = keys::duplicate_id(ns, entity, id);
                let raw = self.exact_unjoined(store, &lookup)?.ok_or(Error::Corrupt)?;
                self.validate_companion(store, &lookup, &raw)?;
                let latest: Timestamp = codec::decode(&raw).map_err(|_| Error::Corrupt)?;
                let (deadline, _) =
                    keys::duplicate_expiry_parts(&base, key).ok_or(Error::Corrupt)?;
                if !value.is_empty() || deadline > latest {
                    return Err(Error::Corrupt);
                }
            }
        }
        Ok(())
    }

    fn stage(&self, store: &FixtureStore, batch: WriteBatch) -> Result<WriteBatch, Error> {
        let mut result = WriteBatch::default();
        let mut staged = BTreeMap::<Key, Key>::new();
        for mutation in batch.into_mutations() {
            let (key, value) = match mutation {
                Mutation::Put { key, value } => (key, Some(value)),
                Mutation::Delete { key } => (key, None),
            };
            self.address(&key)?;
            let physical = self.physical_key(&key)?;
            if let Some(family) = Family::from_key(&key) {
                // Authenticate an existing occupant before either replacement
                // or deletion, even when the domain did not read that row.
                self.exact_unjoined(store, &key)?;
                if let Some(previous) = staged.insert(physical.clone(), key.clone())
                    && previous != key
                {
                    return Err(Error::Corrupt);
                }
                let base = self.family_prefix(key[0]);
                let parts = family
                    .logical_parts(key.strip_prefix(base.as_slice()).ok_or(Error::Address)?)?;
                if let Some(value) = value {
                    result.push_put(physical, parts.seal_input(&value));
                } else {
                    result.push_delete(physical);
                }
            } else if let Some(value) = value {
                result.push_put(physical, value);
            } else {
                result.push_delete(physical);
            }
        }
        Ok(result)
    }
}

#[derive(Clone)]
pub(super) struct IndexStore {
    pub authority: Arc<Authority>,
    store: Arc<Mutex<FixtureStore>>,
}

impl IndexStore {
    pub fn new(authority: Authority, store: FixtureStore) -> Self {
        Self::attach(authority, Arc::new(Mutex::new(store)))
    }

    pub fn attach(authority: Authority, store: Arc<Mutex<FixtureStore>>) -> Self {
        Self {
            authority: Arc::new(authority),
            store,
        }
    }

    pub fn with_store<T>(
        &self,
        run: impl FnOnce(&mut FixtureStore) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut store = self.store.lock().map_err(|_| StorageError::LockPoisoned)?;
        run(&mut store)
    }

    pub fn validate_recovery(&self) -> Result<(), Error> {
        self.with_store(|store| self.authority.verify_index_image(store))
    }

    pub fn has_domain_rows(&self) -> Result<bool, Error> {
        self.with_store(|store| {
            Ok(store
                .scan_keys(b"", 1)?
                .first()
                .is_some_and(|key| key.first().is_some_and(|tag| *tag <= 0x11)))
        })
    }
}

fn storage_error(error: Error) -> StorageError {
    StorageError::Backend {
        operation: "verify protected index fixture",
        detail: error.to_string(),
    }
}

impl StateStore for IndexStore {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.with_store(|store| {
            let value = self.authority.exact_unjoined(store, key)?;
            if let Some(value) = &value {
                self.authority.validate_companion(store, key, value)?;
            }
            Ok(value)
        })
        .map_err(storage_error)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        self.with_store(|store| {
            let batch = self.authority.stage(store, batch)?;
            store.apply(batch, |key| self.authority.address(key))
        })
        .map_err(storage_error)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.with_store(|store| {
            let physical_prefix = self.authority.physical_key(prefix)?;
            let physical_start = if start <= prefix {
                physical_prefix.clone()
            } else {
                self.authority.physical_key(start)?
            };
            let rows = if physical_start == physical_prefix {
                store
                    .scan_keys(&physical_prefix, limit)?
                    .into_iter()
                    .map(|key| {
                        self.authority
                            .checked_row(store, &key)?
                            .ok_or(Error::Corrupt)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                store
                    .scan(&physical_prefix, &physical_start, limit, |key| {
                        self.authority.address(key)
                    })?
                    .into_iter()
                    .map(|(key, value)| self.authority.decode_row(&key, value))
                    .collect::<Result<Vec<_>, _>>()?
            };
            for (key, value) in &rows {
                self.authority.validate_companion(store, key, value)?;
            }
            Ok(rows)
        })
        .map_err(storage_error)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(storage_error(Error::Address))
    }
}

/// The retained fixture's physical adapter. Higher-level owners separate F2,
/// journal, and indexed writes; the index authority still seals every value
/// and constrains every key to the fixed queue and log families.
pub(super) struct RaftBackend(pub IndexStore);

impl ConsensusBackend for RaftBackend {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        if key.first() == Some(&CHECK[0]) {
            return Ok(None);
        }
        self.0.get(key)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        if limit == 0 || prefix.first() == Some(&CHECK[0]) {
            return Ok(Vec::new());
        }
        if !prefix.is_empty() && Family::from_key(prefix).is_none() {
            return self.0.scan_from(prefix, start, limit);
        }
        // HMAC token order is not logical key order. The bounded image and
        // token-family scans must sort before applying the logical cursor.
        let physical_prefix = prefix.first().map_or(&[][..], std::slice::from_ref);
        self.0
            .with_store(|store| {
                let mut rows = Vec::new();
                for physical in store.scan_keys(physical_prefix, 4096)? {
                    if physical == CHECK {
                        continue;
                    }
                    let (key, value) = self
                        .0
                        .authority
                        .checked_row(store, &physical)?
                        .ok_or(Error::Corrupt)?;
                    if key.starts_with(prefix) && key.as_slice() >= start {
                        self.0.authority.validate_companion(store, &key, &value)?;
                        rows.push((key, value));
                    }
                }
                rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                rows.truncate(limit);
                Ok(rows)
            })
            .map_err(storage_error)
    }

    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        if batch.mutations().iter().any(|mutation| match mutation {
            Mutation::Put { key, .. } | Mutation::Delete { key } => key.first() == Some(&CHECK[0]),
        }) {
            return Err(storage_error(Error::Address));
        }
        self.0.apply(batch)
    }
}
