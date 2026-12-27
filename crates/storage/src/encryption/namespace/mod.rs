//! Private physical owner. Only the checked queue catalog can publish an
//! experimental namespace writer outside storage tests.

#[cfg(feature = "namespace-catalog-fixture")]
pub mod catalog;

use std::{collections::BTreeMap, path::Path};

use super::{
    DataKey, Entity, EntityKind, Epoch, Error, FjallStore, KeyRef, MAX_KEY, MAX_VALUE, Mutation,
    OVERHEAD, Record, RotationContext, RotationOperations, RotationTag, Scope, Value,
    WrappedDataKey, WriteBatch, codec::REF_BYTES, new_epoch, open_value, unwrap_key,
};

const PROFILE: u32 = 0x5359_4601;
const CONTROL: &[u8] = b"switchyard/fixture/key/namespace/v1";
const EPOCHS: usize = 256;
const ENTRY: usize = REF_BYTES + size_of::<WrappedDataKey>();
const PAGE: usize = 8;
const BATCH: usize = 256;
const BATCH_BYTES: usize = 8 * 1024 * 1024;

struct Group(Scope);

#[derive(Clone, Copy)]
enum Intent {
    Resume(u64),
    #[cfg(any(test, feature = "namespace-bootstrap-fixture"))]
    Rotate {
        active: u64,
        next: u64,
    },
}

impl Intent {
    fn writer_version(self, retained: u64) -> Result<u64, Error> {
        match self {
            Self::Resume(active) if active == retained => Ok(active),
            #[cfg(any(test, feature = "namespace-bootstrap-fixture"))]
            Self::Rotate { active, next } if active == retained && next > active => Ok(next),
            _ => Err(Error::KeyUnavailable),
        }
    }
}

impl Group {
    fn new(namespace: String, id: [u8; 32]) -> Result<Self, Error> {
        let mut scope = Scope::new(namespace, id)?;
        scope.profile = PROFILE;
        Ok(Self(scope))
    }
}

enum Binding {
    #[cfg(feature = "namespace-bootstrap-fixture")]
    Clock,
    Catalog,
    Queue {
        target: String,
        owner: String,
        generation: u64,
    },
}

impl Binding {
    fn record(&self) -> Record<'_> {
        match self {
            #[cfg(feature = "namespace-bootstrap-fixture")]
            Self::Clock => Record::Clock,
            Self::Catalog => Record::Owner,
            Self::Queue {
                target,
                owner,
                generation,
            } => Record::Entity(Entity {
                target,
                owner,
                kind: EntityKind::Queue,
                generation: *generation,
            }),
        }
    }
}

// One authenticated append-order inventory. The last entry selects the
// active version, including when there are no user records.
#[derive(Default)]
struct Inventory {
    entries: Value,
    keys: BTreeMap<KeyRef, DataKey>,
}

impl Inventory {
    fn entries_len(control_len: usize) -> Result<usize, Error> {
        let len = control_len
            .checked_sub(size_of::<RotationTag>())
            .ok_or(Error::Corrupt)?;
        if !(ENTRY..=EPOCHS * ENTRY).contains(&len) || !len.is_multiple_of(ENTRY) {
            return Err(Error::Corrupt);
        }
        Ok(len)
    }

    fn recover(
        scope: &Scope,
        operations: &dyn RotationOperations,
        bytes: &[u8],
        intent: Intent,
    ) -> Result<(Self, u64), Error> {
        let len = Self::entries_len(bytes.len())?;
        let last = KeyRef::decode(&bytes[len - ENTRY..len - ENTRY + REF_BYTES])?;
        let (bytes, tag) = bytes.split_at(len);
        let tag = tag.try_into().map_err(|_| Error::Corrupt)?;
        operations.verify_rotation(&RotationContext::new(scope, last.version), bytes, tag)?;
        let version = intent.writer_version(last.version)?;
        let mut keys = BTreeMap::new();
        let mut previous = 0;
        for entry in bytes.as_chunks::<ENTRY>().0 {
            let (reference, wrapped) = entry.split_at(REF_BYTES);
            let reference = KeyRef::decode(reference)?;
            if reference.version < previous || keys.contains_key(&reference) {
                return Err(Error::Corrupt);
            }
            previous = reference.version;
            let key = unwrap_key(operations, scope, reference.version, reference, wrapped)?;
            keys.insert(reference, key);
        }
        Ok((
            Self {
                entries: bytes.to_vec(),
                keys,
            },
            version,
        ))
    }

    fn plan(
        &mut self,
        scope: &Scope,
        operations: &dyn RotationOperations,
        version: u64,
    ) -> Result<EpochPlan, Error> {
        if self.keys.len() >= EPOCHS {
            return Err(Error::Limit);
        }
        let (writer, wrapped) =
            new_epoch(operations, scope, version, |id| self.keys.contains_key(&id))?;
        self.entries.extend_from_slice(&writer.reference.encode());
        self.entries.extend_from_slice(&wrapped);
        let tag = operations.sign_rotation(&RotationContext::new(scope, version), &self.entries)?;
        self.entries.extend_from_slice(&tag);
        Ok(EpochPlan {
            writer,
            control: std::mem::take(&mut self.entries),
        })
    }
}

struct EpochPlan {
    writer: Epoch,
    control: Value,
}

impl EpochPlan {
    fn into_batch(self) -> (Epoch, WriteBatch) {
        (
            self.writer,
            WriteBatch::default().put(CONTROL, self.control),
        )
    }
}

struct Reader {
    native: FjallStore,
    scope: Scope,
    inventory: Inventory,
    writer: Option<Epoch>,
}

impl Reader {
    fn open(&self, key: &[u8], value: &[u8], binding: Binding) -> Result<Value, Error> {
        if !(OVERHEAD..=MAX_VALUE + OVERHEAD).contains(&value.len()) {
            return Err(Error::Corrupt);
        }
        open_value(&self.scope, binding.record(), key, value.to_vec(), |id| {
            self.writer
                .as_ref()
                .filter(|writer| writer.reference == id)
                .map(|writer| &writer.key)
                .or_else(|| self.inventory.keys.get(&id))
        })
    }

    fn catalog(&self, key: &[u8]) -> Result<Option<Value>, Error> {
        if !(1..=MAX_KEY).contains(&key.len()) {
            return Err(Error::Limit);
        }
        self.native
            .namespace_catalog(key)?
            .map(|value| self.open(key, &value, Binding::Catalog))
            .transpose()
    }

    fn visit(
        &self,
        resolve: impl Fn(&Self, &[u8]) -> Result<Binding, Error>,
        mut check: impl FnMut(&[u8], &[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut start = Vec::new();
        loop {
            let mut count = 0;
            for row in self.native.namespace_page(std::mem::take(&mut start), PAGE) {
                let (address, frame) = row?;
                if !(1..=MAX_KEY).contains(&address.len()) {
                    return Err(Error::Limit);
                }
                let plain = self.open(&address, &frame, resolve(self, &address)?)?;
                check(&address, &plain)?;
                count += 1;
                if count == PAGE {
                    start.extend_from_slice(&address);
                    start.push(0);
                }
            }
            if count < PAGE {
                return Ok(());
            }
        }
    }
}

struct Store {
    reader: Reader,
    retired: bool,
}

// Move the same exclusive reader and checked facts through both transitions.
// Neither the requested version nor its operations can be switched at staging.
struct Validated<'a, T> {
    reader: Reader,
    operations: &'a dyn RotationOperations,
    version: u64,
    facts: T,
}

impl<T> Validated<'_, T> {
    fn stage(mut self) -> Result<Staged<T>, Error> {
        let (writer, metadata) = self
            .reader
            .inventory
            .plan(&self.reader.scope, self.operations, self.version)?
            .into_batch();
        Ok(Staged {
            reader: self.reader,
            writer,
            metadata,
            facts: self.facts,
        })
    }
}

struct Staged<T> {
    reader: Reader,
    writer: Epoch,
    metadata: WriteBatch,
    facts: T,
}

impl<T> Staged<T> {
    fn publish(self) -> Result<(Store, T), Error> {
        let store = Store::publish(
            self.reader,
            self.writer,
            self.metadata,
            WriteBatch::default(),
        )?;
        Ok((store, self.facts))
    }
}

impl Store {
    fn create(
        path: &Path,
        group: Group,
        operations: &dyn RotationOperations,
        version: u64,
    ) -> Result<Self, Error> {
        Self::initialize(path, group, operations, version, |_, _| {
            Ok(WriteBatch::default())
        })
    }

    fn initialize(
        path: &Path,
        Group(scope): Group,
        operations: &dyn RotationOperations,
        version: u64,
        bootstrap: impl FnOnce(&Scope, &mut Epoch) -> Result<WriteBatch, Error>,
    ) -> Result<Self, Error> {
        let mut inventory = Inventory::default();
        let (mut writer, metadata) = inventory.plan(&scope, operations, version)?.into_batch();
        let records = bootstrap(&scope, &mut writer)?;
        let native = FjallStore::create_envelope_fixture(path, scope.profile)?;
        native.require_empty_fixture()?;
        Self::publish(
            Reader {
                native,
                scope,
                inventory,
                writer: None,
            },
            writer,
            metadata,
            records,
        )
    }

    #[cfg(test)]
    fn reopen(
        path: &Path,
        group: Group,
        operations: &dyn RotationOperations,
        intent: Intent,
        resolve: impl Fn(&Reader, &[u8]) -> Result<Binding, Error>,
        check: impl FnMut(&[u8], &[u8]) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::recover(path, group, operations, intent, |reader| {
            reader.visit(resolve, check)
        })
        .map(|(store, ())| store)
    }

    fn recover<T>(
        path: &Path,
        group: Group,
        operations: &dyn RotationOperations,
        intent: Intent,
        validate: impl FnOnce(&Reader) -> Result<T, Error>,
    ) -> Result<(Self, T), Error> {
        Self::validate(path, group, operations, intent, validate)?
            .stage()?
            .publish()
    }

    fn validate<'a, T>(
        path: &Path,
        Group(scope): Group,
        operations: &'a dyn RotationOperations,
        intent: Intent,
        validate: impl FnOnce(&Reader) -> Result<T, Error>,
    ) -> Result<Validated<'a, T>, Error> {
        let native = FjallStore::recover_envelope_fixture(path, scope.profile)?;
        let control = native.namespace_control(CONTROL)?;
        let (inventory, version) = Inventory::recover(&scope, operations, &control, intent)?;
        let reader = Reader {
            native,
            scope,
            inventory,
            writer: None,
        };
        let facts = validate(&reader)?;
        Ok(Validated {
            reader,
            operations,
            version,
            facts,
        })
    }

    fn publish(
        mut reader: Reader,
        writer: Epoch,
        metadata: WriteBatch,
        records: WriteBatch,
    ) -> Result<Self, Error> {
        reader.native.publish_fixture(metadata, records)?;
        reader.writer = Some(writer);
        Ok(Self {
            reader,
            retired: false,
        })
    }

    fn apply(
        &mut self,
        batch: WriteBatch,
        resolve: impl Fn(&Reader, &[u8]) -> Result<Binding, Error>,
    ) -> Result<(), Error> {
        if self.retired {
            return Err(Error::Retired);
        }
        if batch.mutations().len() > BATCH {
            return Err(Error::Limit);
        }
        let mut sealed = WriteBatch::default();
        let mut remaining = BATCH_BYTES;
        for mutation in batch.into_mutations() {
            let (key, value) = match mutation {
                Mutation::Put { key, value } => (key, Some(value)),
                Mutation::Delete { key } => (key, None),
            };
            if !(1..=MAX_KEY).contains(&key.len())
                || value.as_ref().is_some_and(|v| v.len() > MAX_VALUE)
            {
                return Err(Error::Limit);
            }
            let size = key.len() + value.as_ref().map_or(0, |v| v.len() + OVERHEAD);
            remaining = remaining.checked_sub(size).ok_or(Error::Limit)?;
            let binding = resolve(&self.reader, &key)?;
            if let Some(value) = value {
                let frame = self.reader.writer.as_mut().ok_or(Error::Retired)?.seal(
                    &self.reader.scope,
                    binding.record(),
                    &key,
                    &value,
                )?;
                sealed.push_put(key, frame);
            } else {
                sealed.push_delete(key);
            }
        }
        self.retired = true;
        self.reader
            .native
            .publish_fixture(WriteBatch::default(), sealed)?;
        self.retired = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
