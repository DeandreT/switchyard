//! Fresh-only group bootstrap. No queue identity participates in either singleton.

#[cfg(feature = "namespace-voter-catalog-fixture")]
pub mod voter;

#[cfg(any(test, feature = "namespace-voter-catalog-fixture"))]
const VOTER_PROFILE: u32 = 0x5359_4603;

use std::{collections::BTreeMap, num::NonZeroU64, path::Path};

use domain_scalars::{
    EntityPath, NamespaceName, Timestamp, codec,
    keys::{CLOCK, INDEX_EPOCH},
};
use ring::hmac;

use super::{
    Binding, Error, Facts, Group, Intent, Queue, QueueCatalog, RotationOperations, Store,
    WriteBatch, resolve,
};
use crate::encryption::{
    Epoch, Record, Scope,
    namespace::{Staged, Validated},
};

pub(super) const PROFILE: u32 = 0x5359_4602;

/// Independent, caller-held fixture material. No export or token operation.
pub struct GroupIndexSecret {
    version: NonZeroU64,
    key: hmac::Key,
}

impl GroupIndexSecret {
    pub fn from_key_material(version: u64, material: &[u8; 32]) -> Result<Self, Error> {
        Ok(Self {
            version: NonZeroU64::new(version).ok_or(Error::Address)?,
            key: hmac::Key::new(hmac::HMAC_SHA256, material),
        })
    }

    // Index v1 framing, purpose 4. The entity field is deliberately empty:
    // selecting any catalog entry would change the identity of an empty group.
    fn input(&self, scope: &Scope) -> Vec<u8> {
        let mut input = codec::INDEX_V1.to_vec();
        input.extend_from_slice(&self.version.get().to_be_bytes());
        input.push(4);
        for field in [scope.namespace.as_bytes(), &[], &scope.store_id] {
            input.extend_from_slice(&(field.len() as u32).to_be_bytes());
            input.extend_from_slice(field);
        }
        input
    }

    fn confirmation(&self, scope: &Scope) -> Vec<u8> {
        let mut value = self.version.get().to_be_bytes().to_vec();
        value.extend_from_slice(hmac::sign(&self.key, &self.input(scope)).as_ref());
        value
    }

    fn verify(&self, scope: &Scope, value: &[u8]) -> Result<(), Error> {
        let tag = value
            .strip_prefix(&self.version.get().to_be_bytes())
            .ok_or(Error::Corrupt)?;
        hmac::verify(&self.key, &self.input(scope), tag).map_err(|_| Error::Corrupt)
    }
}

fn group(namespace: &NamespaceName, id: [u8; 32]) -> Result<Group, Error> {
    let mut group = Group::new(namespace.as_str().into(), id)?;
    group.0.profile = PROFILE;
    Ok(group)
}

#[cfg_attr(test, derive(Clone, Debug, Eq, PartialEq))]
struct Controls {
    clock: Vec<u8>,
    index: Vec<u8>,
}

impl Controls {
    fn seal(
        writer: &mut Epoch,
        physical: &Scope,
        common: &Scope,
        clock: Timestamp,
        index: &GroupIndexSecret,
    ) -> Result<Self, Error> {
        let time = codec::encode(&clock).map_err(|_| Error::Corrupt)?;
        Ok(Self {
            clock: writer.seal(physical, Record::Clock, CLOCK, &time)?,
            index: writer.seal(
                physical,
                Record::Owner,
                INDEX_EPOCH,
                &index.confirmation(common),
            )?,
        })
    }
}

fn canonical_clock(raw: &[u8]) -> Result<Timestamp, Error> {
    let time: Timestamp = codec::decode(raw).map_err(|_| Error::Corrupt)?;
    if codec::encode(&time).map_err(|_| Error::Corrupt)? != raw {
        return Err(Error::Corrupt);
    }
    Ok(time)
}

/// Checked scalar facts plus a persistent domain Clock. No plaintext row API.
pub struct NamespaceCatalog {
    catalog: QueueCatalog,
    clock: Timestamp,
}

struct NamespaceFacts {
    namespace: NamespaceName,
    queues: BTreeMap<EntityPath, Queue>,
    clock: Timestamp,
}

impl Staged<NamespaceFacts> {
    fn publish_catalog(self) -> Result<NamespaceCatalog, Error> {
        let (store, facts) = self.publish()?;
        Ok(NamespaceCatalog {
            catalog: QueueCatalog {
                namespace: facts.namespace,
                store,
                queues: facts.queues,
            },
            clock: facts.clock,
        })
    }
}

impl NamespaceCatalog {
    pub fn create(
        path: &Path,
        namespace: NamespaceName,
        id: [u8; 32],
        operations: &dyn RotationOperations,
        active: u64,
        index: &GroupIndexSecret,
    ) -> Result<Self, Error> {
        let clock = Timestamp::UNIX_EPOCH;
        let store = Store::initialize(
            path,
            group(&namespace, id)?,
            operations,
            active,
            |scope, writer| {
                let controls = Controls::seal(writer, scope, scope, clock, index)?;
                Ok(WriteBatch::default()
                    .put(CLOCK, controls.clock)
                    .put(INDEX_EPOCH, controls.index))
            },
        )?;
        Ok(Self {
            catalog: QueueCatalog {
                namespace,
                store,
                queues: Default::default(),
            },
            clock,
        })
    }

    pub fn reopen(
        path: &Path,
        namespace: NamespaceName,
        id: [u8; 32],
        operations: &dyn RotationOperations,
        active: u64,
        index: &GroupIndexSecret,
    ) -> Result<Self, Error> {
        Self::recover(
            path,
            namespace,
            id,
            operations,
            Intent::Resume(active),
            index,
        )
    }

    /// Reopen a stopped namespace under a newer wrapping version, keeping
    /// the exact existing index authority and all retained record bytes.
    pub fn rotate(
        path: &Path,
        namespace: NamespaceName,
        id: [u8; 32],
        operations: &dyn RotationOperations,
        active: u64,
        next: u64,
        index: &GroupIndexSecret,
    ) -> Result<Self, Error> {
        Self::recover(
            path,
            namespace,
            id,
            operations,
            Intent::Rotate { active, next },
            index,
        )
    }

    fn recover(
        path: &Path,
        namespace: NamespaceName,
        id: [u8; 32],
        operations: &dyn RotationOperations,
        intent: Intent,
        index: &GroupIndexSecret,
    ) -> Result<Self, Error> {
        Self::validate(path, namespace, id, operations, intent, index)?
            .stage()?
            .publish_catalog()
    }

    fn validate<'a>(
        path: &Path,
        namespace: NamespaceName,
        id: [u8; 32],
        operations: &'a dyn RotationOperations,
        intent: Intent,
        index: &GroupIndexSecret,
    ) -> Result<Validated<'a, NamespaceFacts>, Error> {
        Store::validate(path, group(&namespace, id)?, operations, intent, |reader| {
            let mut facts = Facts::default();
            let mut clock = None;
            let mut confirmed = false;
            reader.visit(
                |reader, key| match key {
                    CLOCK => Ok(Binding::Clock),
                    INDEX_EPOCH => Ok(Binding::Catalog),
                    _ => resolve(reader, key),
                },
                |key, raw| match key {
                    CLOCK => {
                        clock = Some(canonical_clock(raw)?);
                        Ok(())
                    }
                    INDEX_EPOCH => {
                        index.verify(&reader.scope, raw)?;
                        confirmed = true;
                        Ok(())
                    }
                    _ => facts.observe(key, raw),
                },
            )?;
            if !confirmed {
                return Err(Error::Corrupt);
            }
            Ok(NamespaceFacts {
                namespace,
                clock: clock.ok_or(Error::Corrupt)?,
                queues: facts.finish()?,
            })
        })
    }

    /// Seed a typed queue projection and its Clock together. No independent
    /// Clock write or replacement of retained owners is exposed.
    pub fn insert(
        &mut self,
        owner: EntityPath,
        queue: Queue,
        clock: Timestamp,
    ) -> Result<(), Error> {
        if self.catalog.store.retired {
            return Err(Error::Retired);
        }
        if clock < self.clock {
            return Err(Error::Address);
        }
        self.catalog.seed(owner, queue, Some(clock))?;
        self.clock = clock;
        Ok(())
    }

    pub fn clock(&self) -> Timestamp {
        self.clock
    }

    pub fn queue(&self, owner: &EntityPath) -> Option<&Queue> {
        self.catalog.queue(owner)
    }
}

#[cfg(feature = "namespace-queue-commands-fixture")]
impl NamespaceCatalog {
    /// Check writer authority even for commands that ultimately stage no writes.
    pub fn writable_namespace(&self) -> Result<&NamespaceName, Error> {
        if self.catalog.store.retired {
            return Err(Error::Retired);
        }
        Ok(&self.catalog.namespace)
    }

    /// Replace one live configuration and its derived shadow, retaining both
    /// allocation frontiers and the authenticated head.
    pub fn replace_config(
        &mut self,
        owner: &EntityPath,
        generation: u64,
        config: domain_scalars::QueueConfig,
        clock: Timestamp,
    ) -> Result<(), Error> {
        use domain_scalars::keys;

        self.writable_namespace()?;
        let current = self.catalog.queues.get_mut(owner).ok_or(Error::Address)?;
        if generation != current.generation || clock < self.clock {
            return Err(Error::Address);
        }
        if config == current.config {
            return Ok(());
        }
        let next = Queue { config, ..*current };
        next.validate()?;
        let shadow = owner.dead_letter_queue().map_err(|_| Error::Address)?;
        let mut batch = WriteBatch::default();
        for (endpoint, old, new) in [
            (owner, current.config, next.config),
            (&shadow, current.shadow_config(), next.shadow_config()),
        ] {
            if old != new {
                let value =
                    codec::queue::encode_endpoint(endpoint, &new).map_err(|_| Error::Corrupt)?;
                if value.len() > super::MAX_SCALAR {
                    return Err(Error::Limit);
                }
                batch.push_put(keys::queue_config(&self.catalog.namespace, endpoint), value);
            }
        }
        batch.push_put(CLOCK, codec::encode(&clock).map_err(|_| Error::Corrupt)?);
        self.catalog.store.apply(batch, |reader, key| {
            if key == CLOCK {
                return Ok(Binding::Clock);
            }
            match resolve(reader, key)? {
                binding @ Binding::Queue {
                    generation: live, ..
                } if live == generation => Ok(binding),
                _ => Err(Error::Corrupt),
            }
        })?;
        *current = next;
        self.clock = clock;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
