//! Local, pretrusted Fjall rotation and restore fixture. No archive or
//! general-purpose restore parser is exposed.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use ring::{digest, rand::SecureRandom};

use super::{
    Backend, Error, FixtureStore, Key, MAX_EPOCHS, MAX_PHYSICAL_BYTES, MAX_ROWS, Record,
    RotationContext, RotationOperations, RotationTag, Scope, Value, WrappedDataKey,
    WrappingContext, WrappingFailure, WrappingKey, WrappingOperations, WriteBatch,
    codec::{DataKey, Epoch, KeyRef, MAX_KEY, frame_reference, new_epoch, unwrap_key},
};
use crate::{FjallStore, durable::PROTECTED_FIXTURE_KEY_PREFIX};

const CONTROL: &[u8] = b"switchyard/fixture/key/control/v1";
const MAX_IMAGES: usize = 16;
const REWRITE_ROWS: usize = 4;
type ImageId = [u8; 16];

/// Injected ephemeral fixture keys, selected by exact immutable version.
pub trait FixtureKeyProvider {
    fn key(&self, version: u64) -> Option<&WrappingKey>;
}

impl FixtureKeyProvider for BTreeMap<u64, WrappingKey> {
    fn key(&self, version: u64) -> Option<&WrappingKey> {
        self.get(&version)
    }
}

/// Adapts the original local registry without exposing its keys to the owner.
pub struct FixtureKeyOperations<'a, T: ?Sized>(pub &'a T);

impl<T: FixtureKeyProvider + ?Sized> FixtureKeyOperations<'_, T> {
    fn required(&self, version: u64) -> Result<&WrappingKey, WrappingFailure> {
        self.0
            .key(version)
            .filter(|key| key.version() == version)
            .ok_or(WrappingFailure::Unavailable)
    }
}

impl<T: FixtureKeyProvider + ?Sized> WrappingOperations for FixtureKeyOperations<'_, T> {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        data_key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        self.required(context.version())?.wrap(context, data_key)
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        data_key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        self.required(context.version())?
            .unwrap(context, wrapped, data_key)
    }
}

impl<T: FixtureKeyProvider + ?Sized> RotationOperations for FixtureKeyOperations<'_, T> {
    fn sign_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
    ) -> Result<RotationTag, WrappingFailure> {
        self.required(context.version())?
            .sign_rotation(context, bytes)
    }

    fn verify_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
        tag: &RotationTag,
    ) -> Result<(), WrappingFailure> {
        self.required(context.version())?
            .verify_rotation(context, bytes, tag)
    }
}

pub(super) struct Control {
    active: u64,
    pins: BTreeMap<ImageId, BTreeSet<u64>>,
    tag: RotationTag,
}

impl Control {
    fn sign(
        scope: &Scope,
        active: u64,
        pins: BTreeMap<ImageId, BTreeSet<u64>>,
        operations: &dyn RotationOperations,
    ) -> Result<Self, Error> {
        if active == 0 {
            return Err(Error::KeyUnavailable);
        }
        let tag = operations.sign_rotation(
            &RotationContext::new(scope, active),
            &Self::contents(active, &pins),
        )?;
        Ok(Self { active, pins, tag })
    }

    fn contents(active: u64, pins: &BTreeMap<ImageId, BTreeSet<u64>>) -> Value {
        let mut value = active.to_be_bytes().to_vec();
        value.push(pins.len() as u8);
        for (id, versions) in pins {
            value.extend_from_slice(id);
            value.push(versions.len() as u8);
            for version in versions {
                value.extend_from_slice(&version.to_be_bytes());
            }
        }
        value
    }

    fn bytes(&self) -> Value {
        let mut value = Self::contents(self.active, &self.pins);
        value.extend_from_slice(&self.tag);
        value
    }

    fn verify(&self, scope: &Scope, operations: &dyn RotationOperations) -> Result<(), Error> {
        operations.verify_rotation(
            &RotationContext::new(scope, self.active),
            &Self::contents(self.active, &self.pins),
            &self.tag,
        )?;
        Ok(())
    }

    fn decode(
        scope: &Scope,
        operations: &dyn RotationOperations,
        bytes: &[u8],
    ) -> Result<Self, Error> {
        const MAX: usize = 9 + MAX_IMAGES * (17 + (MAX_EPOCHS + 1) * 8) + 32;
        if !(9 + 32..=MAX).contains(&bytes.len()) {
            return Err(Error::Corrupt);
        }
        let (contents, tag) = bytes.split_at(bytes.len() - 32);
        let active = version(&contents[..8])?;
        let tag = tag.try_into().map_err(|_| Error::Corrupt)?;
        operations.verify_rotation(&RotationContext::new(scope, active), contents, &tag)?;
        let count = contents[8] as usize;
        let mut rest = &contents[9..];
        if count > MAX_IMAGES {
            return Err(Error::Corrupt);
        }
        let mut pins = BTreeMap::new();
        for _ in 0..count {
            let (header, tail) = rest.split_at_checked(17).ok_or(Error::Corrupt)?;
            let size = header[16] as usize;
            if !(1..=MAX_EPOCHS + 1).contains(&size) {
                return Err(Error::Corrupt);
            }
            let (items, tail) = tail.split_at_checked(size * 8).ok_or(Error::Corrupt)?;
            let versions = items
                .as_chunks::<8>()
                .0
                .iter()
                .map(|item| version(item))
                .collect::<Result<BTreeSet<_>, _>>()?;
            let id = header[..16].try_into().map_err(|_| Error::Corrupt)?;
            pins.insert(id, versions);
            rest = tail;
        }
        if !rest.is_empty() || Self::contents(active, &pins) != contents {
            return Err(Error::Corrupt);
        }
        Ok(Self { active, pins, tag })
    }
}

fn version(bytes: &[u8]) -> Result<u64, Error> {
    let value = u64::from_be_bytes(bytes.try_into().map_err(|_| Error::Corrupt)?);
    if value == 0 {
        Err(Error::Corrupt)
    } else {
        Ok(value)
    }
}

fn inventory_key(reference: KeyRef) -> Key {
    let mut address = PROTECTED_FIXTURE_KEY_PREFIX.to_vec();
    address.extend_from_slice(&reference.encode());
    address
}

fn rotating_scope(mut scope: Scope) -> Scope {
    // Separate markers and associated data; old fixture openers cannot adopt
    // a rotating image, and there is no implicit conversion in either direction.
    scope.profile += 2;
    scope
}

/// Opaque ciphertext captured from an exclusive owner. Keeping it pins the
/// required versions at the source, durably across reopen. It is intentionally
/// not serializable, cloneable, transferable to another scope, or self-trusting.
pub struct ProtectedImage {
    id: ImageId,
    control: Value,
    inventory: Vec<(Key, Value)>,
    records: Vec<(Key, Value)>,
    tag: RotationTag,
}

impl std::fmt::Debug for ProtectedImage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProtectedImage")
            .finish_non_exhaustive()
    }
}

fn image_claim(
    id: ImageId,
    inventory: &[(Key, Value)],
    records: &[(Key, Value)],
) -> digest::Digest {
    let mut context = digest::Context::new(&digest::SHA256);
    context.update(b"switchyard/fixture/local-image/v1\0");
    context.update(&id);
    for rows in [inventory, records] {
        context.update(&(rows.len() as u32).to_be_bytes());
        for (key, value) in rows {
            for field in [key, value] {
                context.update(&(field.len() as u32).to_be_bytes());
                context.update(field);
            }
        }
    }
    context.finish()
}

#[derive(Debug)]
pub struct RewritePage {
    pub rewritten: usize,
    /// Inclusive cursor for the next bounded page; a restart can pass `b""`
    /// and skip already current rows without re-encrypting them.
    pub next: Option<Key>,
}

/// A prepared writer epoch borrows its exclusive store until publication or
/// drop. Publishing it calls no wrapping or tag operation.
#[must_use = "drop the preparation to leave the store unchanged"]
pub struct PreparedRotationActivation<'a> {
    store: &'a mut FixtureStore,
    writer: Epoch,
    wrapped: WrappedDataKey,
}

impl PreparedRotationActivation<'_> {
    pub fn publish(self) -> Result<(), Error> {
        let control = self.store.control()?.bytes();
        self.store.publish_epoch(control, self.writer, self.wrapped)
    }
}

impl FixtureStore {
    pub fn create_rotating_fjall(
        path: &Path,
        scope: Scope,
        keys: &impl FixtureKeyProvider,
        active: u64,
    ) -> Result<Self, Error> {
        Self::create_rotating_fjall_with_provider(path, scope, &FixtureKeyOperations(keys), active)
    }

    pub fn create_rotating_fjall_with_provider(
        path: &Path,
        scope: Scope,
        operations: &dyn RotationOperations,
        active: u64,
    ) -> Result<Self, Error> {
        let scope = rotating_scope(scope);
        let control = Control::sign(&scope, active, BTreeMap::new(), operations)?;
        let (writer, wrapped) = new_epoch(operations, &scope, active, |_| false)?;
        let native = FjallStore::create_envelope_fixture(path, scope.profile)?;
        native.require_empty_fixture()?;
        let mut store = Self::rotating(Backend::Fjall(native), scope, control, BTreeMap::new());
        store.publish_epoch(store.control()?.bytes(), writer, wrapped)?;
        Ok(store)
    }

    pub fn recover_rotating_fjall<'a>(
        path: &Path,
        scope: Scope,
        keys: &impl FixtureKeyProvider,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<Self, Error> {
        Self::recover_rotating_fjall_with_provider(
            path,
            scope,
            &FixtureKeyOperations(keys),
            resolve,
        )
    }

    pub fn recover_rotating_fjall_with_provider<'a>(
        path: &Path,
        scope: Scope,
        operations: &dyn RotationOperations,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<Self, Error> {
        let scope = rotating_scope(scope);
        let native = FjallStore::recover_envelope_fixture(path, scope.profile)?;
        let inventory = native.fixture_inventory()?;
        let control = inventory
            .iter()
            .find(|(key, _)| key == CONTROL)
            .ok_or(Error::Corrupt)?;
        let control = Control::decode(&scope, operations, &control.1)?;
        let historical = Self::unwrap_inventory(&scope, operations, &inventory)?;
        let mut store = Self::rotating(Backend::Fjall(native), scope, control, historical);
        let mut cursor = Vec::new();
        let mut total = 0;
        loop {
            let rows = store.backend.scan(b"", &cursor, REWRITE_ROWS)?;
            if rows.is_empty() {
                return Ok(store);
            }
            for (key, value) in rows {
                cursor.clone_from(&key);
                cursor.push(0);
                store.validate_row(key, value, &resolve, &mut total)?;
            }
        }
    }

    fn rotating(
        backend: Backend,
        scope: Scope,
        control: Control,
        historical: BTreeMap<KeyRef, DataKey>,
    ) -> Self {
        Self {
            backend,
            scope,
            historical,
            writer: None,
            sizes: BTreeMap::new(),
            retired: false,
            rotation: Some(control),
            #[cfg(test)]
            write_fault: 0,
        }
    }

    fn unwrap_inventory(
        scope: &Scope,
        operations: &dyn RotationOperations,
        inventory: &[(Key, Value)],
    ) -> Result<BTreeMap<KeyRef, DataKey>, Error> {
        let mut result = BTreeMap::new();
        for (key, wrapped) in inventory {
            if key == CONTROL {
                continue;
            }
            let address = key
                .strip_prefix(PROTECTED_FIXTURE_KEY_PREFIX)
                .ok_or(Error::Corrupt)?;
            let reference = KeyRef::decode(address)?;
            let secret = unwrap_key(operations, scope, reference.version, reference, wrapped)?;
            if result.insert(reference, secret).is_some() || result.len() > MAX_EPOCHS {
                return Err(Error::Corrupt);
            }
        }
        Ok(result)
    }

    fn validate_row<'a>(
        &mut self,
        key: Key,
        value: Value,
        resolve: &impl Fn(&[u8]) -> Result<Record<'a>, Error>,
        total: &mut usize,
    ) -> Result<(), Error> {
        let size = key.len().checked_add(value.len()).ok_or(Error::Limit)?;
        *total = total.checked_add(size).ok_or(Error::Limit)?;
        if *total > MAX_PHYSICAL_BYTES || self.sizes.len() == MAX_ROWS {
            return Err(Error::Limit);
        }
        self.open(resolve(&key)?, &key, value)?;
        if self.sizes.insert(key, size).is_some() {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    fn control(&self) -> Result<&Control, Error> {
        self.check_usable()?;
        self.rotation.as_ref().ok_or(Error::Address)
    }

    pub fn active_wrapping_version(&self) -> Result<u64, Error> {
        Ok(self.control()?.active)
    }

    /// Check read-only whether this recovered store has room for a writer.
    pub fn check_rotation_activation(&self) -> Result<(), Error> {
        self.control()?;
        if self.writer.is_some() {
            return Err(Error::Address);
        }
        self.require_epoch_capacity()
    }

    fn native(&self) -> Result<&FjallStore, Error> {
        match &self.backend {
            Backend::Fjall(native) => Ok(native),
            Backend::Memory(_) => Err(Error::Address),
        }
    }

    fn publish_control(&mut self, metadata: WriteBatch) -> Result<(), Error> {
        self.retired = true;
        self.native()?
            .publish_fixture(metadata, WriteBatch::default())?;
        self.retired = false;
        Ok(())
    }

    /// Called only after validation of the caller's original logical schema.
    /// Allocates a fresh data key under the persisted active wrapping version.
    pub fn activate_rotation(&mut self, keys: &impl FixtureKeyProvider) -> Result<(), Error> {
        self.prepare_rotation_activation(&FixtureKeyOperations(keys))?
            .publish()
    }

    /// Verify the retained control tag and prepare a fresh wrapped data key
    /// without publishing an inventory row or enabling a writer.
    pub fn prepare_rotation_activation(
        &mut self,
        operations: &dyn RotationOperations,
    ) -> Result<PreparedRotationActivation<'_>, Error> {
        self.check_rotation_activation()?;
        let control = self.control()?;
        control.verify(&self.scope, operations)?;
        let (writer, wrapped) = self.prepare_epoch(control.active, operations)?;
        Ok(PreparedRotationActivation {
            store: self,
            writer,
            wrapped,
        })
    }

    pub fn rotate_to(&mut self, keys: &impl FixtureKeyProvider, active: u64) -> Result<(), Error> {
        self.rotate_to_with_provider(&FixtureKeyOperations(keys), active)
    }

    pub fn rotate_to_with_provider(
        &mut self,
        operations: &dyn RotationOperations,
        active: u64,
    ) -> Result<(), Error> {
        let control = self.control()?;
        if self.writer.is_none() || active <= control.active {
            return Err(Error::Address);
        }
        self.require_epoch_capacity()?;
        let next = Control::sign(&self.scope, active, control.pins.clone(), operations)?;
        let (writer, wrapped) = self.prepare_epoch(active, operations)?;
        self.publish_epoch(next.bytes(), writer, wrapped)?;
        self.rotation = Some(next);
        Ok(())
    }

    fn require_epoch_capacity(&self) -> Result<(), Error> {
        if self.historical.len() + usize::from(self.writer.is_some()) >= MAX_EPOCHS {
            return Err(Error::Limit);
        }
        Ok(())
    }

    fn prepare_epoch(
        &self,
        active: u64,
        operations: &dyn RotationOperations,
    ) -> Result<(Epoch, WrappedDataKey), Error> {
        new_epoch(operations, &self.scope, active, |reference| {
            self.historical.contains_key(&reference)
                || self
                    .writer
                    .as_ref()
                    .is_some_and(|previous| previous.reference == reference)
        })
    }

    fn publish_epoch(
        &mut self,
        control: Value,
        epoch: Epoch,
        wrapped: WrappedDataKey,
    ) -> Result<(), Error> {
        // The active version and the key it selects reach disk in one batch.
        self.publish_control(
            WriteBatch::default()
                .put(CONTROL.to_vec(), control)
                .put(inventory_key(epoch.reference), wrapped.to_vec()),
        )?;
        if let Some(previous) = self.writer.replace(epoch) {
            self.historical.insert(previous.reference, previous.key);
        }
        Ok(())
    }

    pub fn rewrite_page<'a>(
        &mut self,
        start: &[u8],
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
    ) -> Result<RewritePage, Error> {
        let active = self.control()?.active;
        if self.writer.is_none() {
            return Err(Error::KeyUnavailable);
        }
        if start.len() > MAX_KEY + 1 {
            return Err(Error::Limit);
        }
        let rows = self.backend.scan(b"", start, REWRITE_ROWS)?;
        let next = if rows.len() == REWRITE_ROWS {
            let mut cursor = rows.last().ok_or(Error::Corrupt)?.0.clone();
            cursor.push(0);
            Some(cursor)
        } else {
            None
        };
        let mut batch = WriteBatch::default();
        for (key, frame) in rows {
            let reference = frame_reference(&frame)?;
            let value = self.open(resolve(&key)?, &key, frame)?;
            if reference.version != active {
                batch.push_put(key, value);
            }
        }
        let rewritten = batch.mutations().len();
        if !batch.is_empty() {
            self.apply(batch, resolve)?;
        }
        Ok(RewritePage { rewritten, next })
    }

    pub fn capture_protected_image(
        &mut self,
        keys: &impl FixtureKeyProvider,
    ) -> Result<ProtectedImage, Error> {
        self.capture_protected_image_with_provider(&FixtureKeyOperations(keys))
    }

    pub fn capture_protected_image_with_provider(
        &mut self,
        operations: &dyn RotationOperations,
    ) -> Result<ProtectedImage, Error> {
        let control = self.control()?;
        if control.pins.len() == MAX_IMAGES {
            return Err(Error::Limit);
        }
        let mut id = [0; 16];
        ring::rand::SystemRandom::new()
            .fill(&mut id)
            .map_err(|_| Error::Entropy)?;
        if control.pins.contains_key(&id) {
            return Err(Error::Entropy);
        }
        let records = self.backend.scan(b"", b"", MAX_ROWS)?;
        let references = records
            .iter()
            .map(|(_, frame)| frame_reference(frame))
            .collect::<Result<BTreeSet<_>, _>>()?;
        let inventory: Vec<_> = self
            .native()?
            .fixture_inventory()?
            .into_iter()
            .filter(|(key, _)| {
                key.strip_prefix(PROTECTED_FIXTURE_KEY_PREFIX)
                    .and_then(|suffix| KeyRef::decode(suffix).ok())
                    .is_some_and(|reference| references.contains(&reference))
            })
            .collect();
        let mut versions = references
            .iter()
            .map(|reference| reference.version)
            .collect::<BTreeSet<_>>();
        versions.insert(control.active);
        control.verify(&self.scope, operations)?;
        let mut pins = control.pins.clone();
        pins.insert(id, versions);
        let updated = Control::sign(&self.scope, control.active, pins, operations)?;
        let bytes = updated.bytes();
        let claim = image_claim(id, &inventory, &records);
        let tag = operations.sign_rotation(
            &RotationContext::new(&self.scope, updated.active),
            claim.as_ref(),
        )?;
        self.publish_control(WriteBatch::default().put(CONTROL.to_vec(), bytes.clone()))?;
        self.rotation = Some(updated);
        Ok(ProtectedImage {
            id,
            control: bytes,
            inventory,
            records,
            tag,
        })
    }

    /// A refused release returns the only handle that can clear the pin.
    pub fn release_protected_image(
        &mut self,
        keys: &impl FixtureKeyProvider,
        image: ProtectedImage,
    ) -> Result<(), Box<(Error, ProtectedImage)>> {
        self.release_protected_image_with_provider(&FixtureKeyOperations(keys), image)
    }

    pub fn release_protected_image_with_provider(
        &mut self,
        operations: &dyn RotationOperations,
        image: ProtectedImage,
    ) -> Result<(), Box<(Error, ProtectedImage)>> {
        self.release_image_pin(operations, image.id)
            .map_err(|error| Box::new((error, image)))
    }

    fn release_image_pin(
        &mut self,
        operations: &dyn RotationOperations,
        id: ImageId,
    ) -> Result<(), Error> {
        let control = self.control()?;
        let mut pins = control.pins.clone();
        if pins.remove(&id).is_none() {
            return Err(Error::Address);
        }
        control.verify(&self.scope, operations)?;
        let updated = Control::sign(&self.scope, control.active, pins, operations)?;
        self.publish_control(WriteBatch::default().put(CONTROL.to_vec(), updated.bytes()))?;
        self.rotation = Some(updated);
        Ok(())
    }

    /// Validates all required keys and authenticated ciphertext before creating
    /// an empty target. The logical owner can refuse publication via `verify`.
    /// The restored owner has no writer until explicit logical recovery.
    pub fn restore_rotating_fjall<'a>(
        path: &Path,
        scope: Scope,
        keys: &impl FixtureKeyProvider,
        image: &ProtectedImage,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
        verify: impl FnOnce(&Self) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::restore_rotating_fjall_with_provider(
            path,
            scope,
            &FixtureKeyOperations(keys),
            image,
            resolve,
            verify,
        )
    }

    pub fn restore_rotating_fjall_with_provider<'a>(
        path: &Path,
        scope: Scope,
        operations: &dyn RotationOperations,
        image: &ProtectedImage,
        resolve: impl Fn(&[u8]) -> Result<Record<'a>, Error>,
        verify: impl FnOnce(&Self) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let scope = rotating_scope(scope);
        let captured = Control::decode(&scope, operations, &image.control)?;
        let claim = image_claim(image.id, &image.inventory, &image.records);
        operations.verify_rotation(
            &RotationContext::new(&scope, captured.active),
            claim.as_ref(),
            &image.tag,
        )?;
        let pins = captured.pins.get(&image.id).ok_or(Error::Corrupt)?;
        let refs = image
            .records
            .iter()
            .map(|(_, frame)| frame_reference(frame))
            .collect::<Result<BTreeSet<_>, _>>()?;
        let mut versions = refs
            .iter()
            .map(|reference| reference.version)
            .collect::<BTreeSet<_>>();
        versions.insert(captured.active);
        if &versions != pins {
            return Err(Error::Corrupt);
        }
        let historical = Self::unwrap_inventory(&scope, operations, &image.inventory)?;
        if !historical.keys().eq(refs.iter()) {
            return Err(Error::Corrupt);
        }
        let control = Control::sign(&scope, captured.active, BTreeMap::new(), operations)?;
        let mut store = Self::rotating(
            Backend::Memory(crate::MemoryStore::default()),
            scope,
            control,
            historical,
        );
        let mut previous: Option<&[u8]> = None;
        let mut total = 0;
        let mut records = WriteBatch::default();
        for (key, value) in &image.records {
            if previous.is_some_and(|previous| previous >= key.as_slice()) {
                return Err(Error::Corrupt);
            }
            store.validate_row(key.clone(), value.clone(), &resolve, &mut total)?;
            records.push_put(key.clone(), value.clone());
            previous = Some(key);
        }
        store.backend.commit(records.clone())?;
        verify(&store)?;
        let native = FjallStore::create_envelope_fixture(path, store.scope.profile)?;
        native.require_empty_fixture()?;
        let mut metadata = WriteBatch::default().put(CONTROL.to_vec(), store.control()?.bytes());
        for (key, wrapped) in &image.inventory {
            metadata.push_put(key.clone(), wrapped.clone());
        }
        native.publish_fixture(metadata, records)?;
        store.backend = Backend::Fjall(native);
        Ok(store)
    }

    pub fn retire_fixture_version(&mut self, version: u64) -> Result<(), Error> {
        let control = self.control()?;
        if version == 0
            || version >= control.active
            || control.pins.values().any(|pin| pin.contains(&version))
        {
            return Err(Error::VersionInUse);
        }
        for key in self.backend.scan_keys(b"", MAX_ROWS)? {
            let frame = self.backend.read(&key)?.ok_or(Error::Corrupt)?;
            if frame_reference(&frame)?.version == version {
                return Err(Error::VersionInUse);
            }
        }
        let retired = self
            .historical
            .keys()
            .copied()
            .filter(|reference| reference.version == version)
            .collect::<Vec<_>>();
        if !retired.is_empty() {
            let mut metadata = WriteBatch::default();
            for reference in &retired {
                metadata.push_delete(inventory_key(*reference));
            }
            self.publish_control(metadata)?;
            for reference in retired {
                self.historical.remove(&reference);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
