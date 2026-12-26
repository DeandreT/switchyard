//! AES-GCM record storage for isolated, non-serving namespace fixtures.
//!
//! This exclusive owner is not a StateStore or ConsensusBackend. A fixture
//! must supply trusted record contexts and validate its logical composition.
//! No raw writer, plaintext snapshot or peer/server integration is exposed.

mod codec;
#[cfg(any(test, feature = "namespace-catalog-fixture"))]
mod namespace;
#[cfg(feature = "namespace-catalog-fixture")]
pub use namespace::catalog;
mod provider;
mod rotation;

use std::{collections::BTreeMap, path::Path};

use thiserror::Error;

use crate::durable::PROTECTED_FIXTURE_KEY_PREFIX;
use crate::{FjallStore, Key, MemoryStore, Mutation, StateStore, StorageError, Value, WriteBatch};
use codec::{
    DataKey, Epoch, KeyRef, MAX_KEY, MAX_VALUE, OVERHEAD, new_epoch, open_value, unwrap_key,
};

pub use codec::WrappingKey;
pub use provider::{
    RotationContext, RotationOperations, RotationTag, WrappedDataKey, WrappingContext,
    WrappingFailure, WrappingOperations,
};
pub use rotation::{
    FixtureKeyOperations, FixtureKeyProvider, PreparedRotationActivation, ProtectedImage,
    RewritePage,
};

// Reserved for this non-serving fixture only, not a production profile number.
pub const PROFILE: u32 = 0x5359_4501;
const INDEXED_PROFILE: u32 = 0x5359_4502;
pub const APPLICATION_PROFILE: u32 = 0x5359_4505;
pub const ROTATING_APPLICATION_PROFILE: u32 = APPLICATION_PROFILE + 2;
pub(super) const MAX_EPOCHS: usize = 64;
const MAX_ROWS: usize = 4096;
const MAX_PHYSICAL_BYTES: usize = 32 * 1024 * 1024;
const PAGE: usize = 32;

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("a protected fixture requires a fresh directory")]
    NotFresh,
    #[error("unsupported protected envelope version")]
    EnvelopeVersion,
    #[error("protected fixture integrity or record framing failure")]
    Corrupt,
    #[error("required fixture key version is unavailable")]
    KeyUnavailable,
    #[error("protected fixture has no trusted binding for this address")]
    Address,
    #[error("protected fixture bound exceeded")]
    Limit,
    #[error("protected fixture nonce or data-key budget is exhausted")]
    EpochExhausted,
    #[error("could not generate a fresh fixture secret")]
    Entropy,
    #[error("protected fixture writer is retired; reopen before further use")]
    Retired,
    #[error("fixture wrapping-key version is active or still referenced")]
    VersionInUse,
}

impl From<WrappingFailure> for Error {
    fn from(failure: WrappingFailure) -> Self {
        match failure {
            WrappingFailure::Unavailable => Self::KeyUnavailable,
            WrappingFailure::Integrity => Self::Corrupt,
        }
    }
}

pub struct Scope {
    namespace: String,
    store_id: [u8; 32],
    profile: u32,
}

impl Scope {
    /// The caller supplies the canonical namespace and stable logical store
    /// identity from independent fixture authority, never from a stored row.
    pub fn new(namespace: String, store_id: [u8; 32]) -> Result<Self, Error> {
        if namespace.is_empty()
            || namespace.len() > MAX_KEY
            || namespace.bytes().any(|byte| byte.is_ascii_control())
            || store_id == [0; 32]
        {
            return Err(Error::Address);
        }
        Ok(Self {
            namespace,
            store_id,
            profile: PROFILE,
        })
    }

    /// A separate, incompatible fixture profile for tokenized indexes.
    pub fn with_protected_indexes(mut self) -> Self {
        self.profile = INDEXED_PROFILE;
        self
    }

    /// Isolated local journal and tokenized queue composition.
    pub fn with_protected_application(mut self) -> Self {
        self.profile = APPLICATION_PROFILE;
        self
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum EntityKind {
    Queue = 1,
    Topic = 2,
    Subscription = 3,
}

#[derive(Clone, Copy)]
pub struct Entity<'a> {
    pub target: &'a str,
    pub owner: &'a str,
    pub kind: EntityKind,
    pub generation: u64,
}

#[derive(Clone, Copy)]
pub enum Record<'a> {
    Clock,
    Owner,
    Entity(Entity<'a>),
    Journal,
    Checkpoint,
    Consensus,
}

enum Backend {
    Memory(MemoryStore),
    Fjall(FjallStore),
}

impl Backend {
    fn read(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        match self {
            Self::Memory(store) => store.get(key),
            Self::Fjall(store) => store.get(key),
        }
    }

    fn scan(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        match self {
            Self::Memory(store) => store.scan_from(prefix, start, limit),
            Self::Fjall(store) => store.scan_from(prefix, start, limit),
        }
    }

    fn commit(&self, batch: WriteBatch) -> Result<(), StorageError> {
        match self {
            Self::Memory(store) => store.apply(batch),
            Self::Fjall(store) => store.apply(batch),
        }
    }

    fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        match self {
            Self::Memory(store) => store.scan_keys(prefix, limit),
            Self::Fjall(store) => store.scan_keys(prefix, limit),
        }
    }
}

pub struct FixtureStore {
    backend: Backend,
    scope: Scope,
    historical: BTreeMap<KeyRef, DataKey>,
    writer: Option<Epoch>,
    sizes: BTreeMap<Key, usize>,
    retired: bool,
    rotation: Option<rotation::Control>,
    #[cfg(test)]
    write_fault: u8,
}

impl FixtureStore {
    pub fn memory(scope: Scope, key: &WrappingKey) -> Result<Self, Error> {
        let mut store = Self::without_writer(Backend::Memory(MemoryStore::default()), scope);
        store.start_epoch(key)?;
        Ok(store)
    }

    pub fn create_fjall(path: &Path, scope: Scope, key: &WrappingKey) -> Result<Self, Error> {
        Self::create_fjall_with_provider(path, scope, key.version(), key)
    }

    /// Create the existing non-rotating fixture profile. Wrap the first data
    /// key before opening the native directory, so provider refusal publishes
    /// neither a marker nor an inventory or record.
    pub fn create_fjall_with_provider(
        path: &Path,
        scope: Scope,
        version: u64,
        provider: &dyn WrappingOperations,
    ) -> Result<Self, Error> {
        let (epoch, wrapped) = new_epoch(provider, &scope, version, |_| false)?;
        let native = FjallStore::create_envelope_fixture(path, scope.profile)?;
        native.require_empty_fixture()?;
        let mut store = Self::without_writer(Backend::Fjall(native), scope);
        store.publish_writer(epoch, wrapped)?;
        Ok(store)
    }

    fn without_writer(backend: Backend, scope: Scope) -> Self {
        Self {
            backend,
            scope,
            historical: BTreeMap::new(),
            writer: None,
            sizes: BTreeMap::new(),
            retired: false,
            rotation: None,
            #[cfg(test)]
            write_fault: 0,
        }
    }

    /// Fully authenticates the bounded physical image before returning even
    /// a read-only view. The logical owner must check its own schema/frontiers
    /// before calling `start_epoch`; unavailable keys cause no logical writes.
    pub fn recover_fjall<'a>(
        path: &Path,
        scope: Scope,
        key: Option<&WrappingKey>,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<Self, Error> {
        match key {
            Some(key) => {
                Self::recover_fjall_with_provider(path, scope, key.version(), key, resolve)
            }
            None => Self::recover_fjall_inner(path, scope, None, resolve),
        }
    }

    /// Verify the exact independently authorized version and authenticate
    /// every inventory entry and row. The result has no write epoch.
    pub fn recover_fjall_with_provider<'a>(
        path: &Path,
        scope: Scope,
        version: u64,
        provider: &dyn WrappingOperations,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<Self, Error> {
        Self::recover_fjall_inner(path, scope, Some((version, provider)), resolve)
    }

    fn recover_fjall_inner<'a>(
        path: &Path,
        scope: Scope,
        authorization: Option<(u64, &dyn WrappingOperations)>,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<Self, Error> {
        let native = FjallStore::recover_envelope_fixture(path, scope.profile)?;
        let inventory = native.fixture_inventory()?;
        if inventory.is_empty() || inventory.len() > MAX_EPOCHS {
            return Err(Error::Corrupt);
        }
        let (version, provider) = authorization.ok_or(Error::KeyUnavailable)?;
        let mut store = Self::without_writer(Backend::Fjall(native), scope);
        for (address, wrapped) in inventory {
            let reference = address
                .strip_prefix(PROTECTED_FIXTURE_KEY_PREFIX)
                .ok_or(Error::Corrupt)?;
            let reference = KeyRef::decode(reference)?;
            let key = unwrap_key(provider, &store.scope, version, reference, &wrapped)?;
            store.historical.insert(reference, key);
        }
        let mut start = Vec::new();
        let mut total = 0;
        loop {
            let page = store.backend.scan(b"", &start, PAGE)?;
            if page.is_empty() {
                break;
            }
            for (address, sealed) in page {
                let size = address.len() + sealed.len();
                total += size;
                if total > MAX_PHYSICAL_BYTES || store.sizes.len() == MAX_ROWS {
                    return Err(Error::Limit);
                }
                store.open(resolve(&address)?, &address, sealed)?;
                start.clone_from(&address);
                start.push(0);
                store.sizes.insert(address, size);
            }
        }
        Ok(store)
    }

    /// Start an exclusive writer epoch after logical recovery validation. The
    /// wrapping key must open the original inventory; version rotation is not
    /// supported by this fixture. No epoch is reused, including after an error.
    pub fn start_epoch(&mut self, key: &WrappingKey) -> Result<(), Error> {
        self.start_epoch_with_provider(key.version(), key)
    }

    /// After the caller validates its logical frontiers, publish one fresh
    /// writer epoch using the exact existing profile/version. Provider refusal
    /// leaves the recovered owner read-only and eligible for a later retry.
    pub fn start_epoch_with_provider(
        &mut self,
        version: u64,
        provider: &dyn WrappingOperations,
    ) -> Result<(), Error> {
        self.check_usable()?;
        if self.writer.is_some() || self.rotation.is_some() {
            return Err(Error::Address);
        }
        if self.historical.len() == MAX_EPOCHS {
            return Err(Error::Limit);
        }
        if let Backend::Fjall(native) = &self.backend {
            // Activation may use a different provider from recovery. Verify
            // the complete retained inventory before publishing a writer.
            let inventory = native.fixture_inventory()?;
            if inventory.len() != self.historical.len() {
                return Err(Error::Corrupt);
            }
            for (address, wrapped) in inventory {
                let reference = KeyRef::decode(
                    address
                        .strip_prefix(PROTECTED_FIXTURE_KEY_PREFIX)
                        .ok_or(Error::Corrupt)?,
                )?;
                let verified = unwrap_key(provider, &self.scope, version, reference, &wrapped)?;
                if !self
                    .historical
                    .get(&reference)
                    .is_some_and(|known| known.same_key(&verified))
                {
                    return Err(Error::Corrupt);
                }
            }
        }
        let (epoch, wrapped) = new_epoch(provider, &self.scope, version, |reference| {
            self.historical.contains_key(&reference)
        })?;
        self.publish_writer(epoch, wrapped)
    }

    fn publish_writer(&mut self, epoch: Epoch, wrapped: WrappedDataKey) -> Result<(), Error> {
        if let Backend::Fjall(native) = &self.backend {
            let mut address = PROTECTED_FIXTURE_KEY_PREFIX.to_vec();
            address.extend_from_slice(&epoch.reference.encode());
            self.retired = true;
            native.persist_fixture_key(address, wrapped.to_vec())?;
            self.retired = false;
        }
        self.writer = Some(epoch);
        Ok(())
    }

    fn check_usable(&self) -> Result<(), Error> {
        if self.retired {
            Err(Error::Retired)
        } else {
            Ok(())
        }
    }

    fn open(&self, record: Record<'_>, key: &[u8], value: Value) -> Result<Value, Error> {
        open_value(&self.scope, record, key, value, |reference| {
            self.writer
                .as_ref()
                .filter(|epoch| epoch.reference == reference)
                .map(|epoch| &epoch.key)
                .or_else(|| self.historical.get(&reference))
        })
    }

    pub fn read(&self, record: Record<'_>, key: &[u8]) -> Result<Option<Value>, Error> {
        self.check_usable()?;
        self.backend
            .read(key)?
            .map(|sealed| self.open(record, key, sealed))
            .transpose()
    }

    pub fn scan<'a>(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<Vec<(Key, Value)>, Error> {
        self.check_usable()?;
        if limit > MAX_ROWS {
            return Err(Error::Limit);
        }
        self.backend
            .scan(prefix, start, limit)?
            .into_iter()
            .map(|(key, sealed)| {
                let value = self.open(resolve(&key)?, &key, sealed)?;
                Ok((key, value))
            })
            .collect()
    }

    /// Read ciphertext for fixture evidence. There is no plaintext snapshot.
    pub fn ciphertext(&self, key: &[u8]) -> Result<Option<Value>, Error> {
        self.check_usable()?;
        self.backend.read(key).map_err(Error::from)
    }

    pub fn fixture_profile(&self) -> Result<u32, Error> {
        self.check_usable()?;
        Ok(self.scope.profile)
    }

    /// Candidate enumeration only. Results are untrusted until authenticated
    /// through a subsequent scoped read under this exclusive owner.
    pub fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, Error> {
        self.check_usable()?;
        if limit > MAX_ROWS {
            return Err(Error::Limit);
        }
        self.backend.scan_keys(prefix, limit).map_err(Error::from)
    }

    /// Read-only headroom check for an exclusive fixture that will publish a
    /// whole logical operation in several separately durable phases.
    pub fn require_headroom(&self, rows: usize, bytes: usize) -> Result<(), Error> {
        self.check_usable()?;
        let used: usize = self.sizes.values().sum();
        if rows > MAX_ROWS - self.sizes.len() || bytes > MAX_PHYSICAL_BYTES - used {
            return Err(Error::Limit);
        }
        Ok(())
    }

    pub fn apply<'a>(
        &mut self,
        batch: WriteBatch,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<(), Error> {
        self.check_usable()?;
        let writer = self.writer.as_mut().ok_or(Error::KeyUnavailable)?;
        if batch.mutations().len() > MAX_ROWS {
            return Err(Error::Limit);
        }
        let mut sizes = self.sizes.clone();
        let mut staged_bytes = 0;
        let mut sealed = WriteBatch::default();
        for mutation in batch.into_mutations() {
            match mutation {
                Mutation::Put { key, value } => {
                    if key.len() > MAX_KEY || value.len() > MAX_VALUE {
                        return Err(Error::Limit);
                    }
                    let size = key.len() + value.len() + OVERHEAD;
                    staged_bytes += size;
                    if staged_bytes > MAX_PHYSICAL_BYTES {
                        return Err(Error::Limit);
                    }
                    let value = writer.seal(&self.scope, resolve(&key)?, &key, &value)?;
                    sizes.insert(key.clone(), size);
                    sealed.push_put(key, value);
                }
                Mutation::Delete { key } => {
                    resolve(&key)?;
                    if key.is_empty() || key.len() > MAX_KEY {
                        return Err(Error::Limit);
                    }
                    staged_bytes += key.len();
                    if staged_bytes > MAX_PHYSICAL_BYTES {
                        return Err(Error::Limit);
                    }
                    sizes.remove(&key);
                    sealed.push_delete(key);
                }
            }
        }
        if sizes.len() > MAX_ROWS || sizes.values().sum::<usize>() > MAX_PHYSICAL_BYTES {
            return Err(Error::Limit);
        }
        self.retired = true;
        #[cfg(test)]
        let fault = std::mem::take(&mut self.write_fault);
        #[cfg(test)]
        if fault == 1 {
            return Err(Error::Retired);
        }
        self.backend.commit(sealed)?;
        #[cfg(test)]
        if fault == 2 {
            return Err(Error::Retired);
        }
        self.sizes = sizes;
        self.retired = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
