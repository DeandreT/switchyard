//! Non-serving queue scalar projection. The only reads are exact lookups of
//! completed facts. Neither recovery nor insertion takes an external policy.
//!
//! ```compile_fail
//! use storage::encryption::catalog::Validation;
//! ```
//! ```compile_fail
//! use storage::encryption::catalog::QueuePair;
//! ```
//! ```compile_fail
//! use storage::encryption::catalog::Store;
//! ```
//! ```compile_fail
//! use storage::encryption::catalog::QueueCatalog;
//! fn inject(catalog: &mut QueueCatalog) {
//!     catalog.insert("queue", 9, vec![0]).unwrap();
//! }
//! ```
//! ```compile_fail
//! use storage::encryption::catalog::QueueCatalog;
//! fn bypass() { let _ = QueueCatalog::reopen::<()>; }
//! ```

#[cfg(feature = "namespace-bootstrap-fixture")]
mod bootstrap;
#[cfg(feature = "namespace-voter-catalog-fixture")]
pub use bootstrap::voter;
#[cfg(feature = "namespace-bootstrap-fixture")]
pub use bootstrap::{GroupIndexSecret, NamespaceCatalog};

use super::{Binding, Error, Group, Intent, Reader, RotationOperations, Store, WriteBatch};
use domain_scalars::{
    EntityPath, NamespaceName, QueueConfig, QueueCounters, Timestamp, codec,
    head::{Kind, Record, decode_live},
    identifier::{DEAD_LETTER_QUEUE_SUFFIX, primary},
    keys::{self, TAG_ENTITY_METADATA, TAG_QUEUE_CONFIG, TAG_QUEUE_COUNTERS},
};
use std::{collections::BTreeMap, path::Path};

const MAX_QUEUES: usize = 2048;
const MAX_SCALAR: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Queue {
    pub generation: u64,
    pub config: QueueConfig,
    pub counters: QueueCounters,
    pub shadow_counters: QueueCounters,
}

impl Queue {
    pub fn shadow_config(&self) -> QueueConfig {
        self.config.dead_letter_shadow()
    }

    fn validate(&self) -> Result<(), Error> {
        self.config.validate().map_err(|_| Error::Corrupt)?;
        if self.generation == 0
            || self.config.requires_session
            || self.config.requires_duplicate_detection
            || self.config.capacity.is_finite()
            || self.counters.next_sequence == 0
            || self.counters.next_lock_token == 0
            || self.shadow_counters.next_lock_token == 0
            || self.shadow_counters.next_sequence != 1
            || (self.counters.next_sequence == 1
                && (self.counters.next_lock_token > 1 || self.shadow_counters.next_lock_token > 1))
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}

pub struct QueueCatalog {
    namespace: NamespaceName,
    store: Store,
    queues: BTreeMap<EntityPath, Queue>,
}

impl QueueCatalog {
    pub fn create(
        path: &Path,
        namespace: NamespaceName,
        group: [u8; 32],
        operations: &dyn RotationOperations,
        version: u64,
    ) -> Result<Self, Error> {
        let scope = Group::new(namespace.as_str().into(), group)?;
        Ok(Self {
            namespace,
            store: Store::create(path, scope, operations, version)?,
            queues: BTreeMap::new(),
        })
    }

    pub fn reopen(
        path: &Path,
        namespace: NamespaceName,
        group: [u8; 32],
        operations: &dyn RotationOperations,
        version: u64,
    ) -> Result<Self, Error> {
        let scope = Group::new(namespace.as_str().into(), group)?;
        let (store, queues) =
            Store::recover(path, scope, operations, Intent::Resume(version), |reader| {
                let mut facts = Facts::default();
                reader.visit(resolve, |key, value| facts.observe(key, value))?;
                facts.finish()
            })?;
        Ok(Self {
            namespace,
            store,
            queues,
        })
    }

    /// Atomically seed a new pair. Both endpoint bindings and the live head
    /// derive from the same generation; the shadow is always derived locally.
    pub fn insert(&mut self, owner: EntityPath, queue: Queue) -> Result<(), Error> {
        self.seed(owner, queue, None)
    }

    fn seed(
        &mut self,
        owner: EntityPath,
        queue: Queue,
        clock: Option<Timestamp>,
    ) -> Result<(), Error> {
        if self.store.retired {
            return Err(Error::Retired);
        }
        if self.queues.len() >= MAX_QUEUES {
            return Err(Error::Limit);
        }
        if !primary(&owner) || self.queues.contains_key(&owner) {
            return Err(Error::Address);
        }
        queue.validate()?;
        let shadow = owner.dead_letter_queue().map_err(|_| Error::Address)?;
        let head = Record {
            generation: queue.generation,
            kind: Kind::Queue,
            retired: false,
        };
        let mut batch = WriteBatch::default();
        if let Some(time) = clock {
            batch.push_put(
                keys::CLOCK,
                codec::encode(&time).map_err(|_| Error::Corrupt)?,
            );
        }
        batch.push_put(
            keys::entity_metadata(&self.namespace, &owner),
            codec::encode(&head).map_err(|_| Error::Corrupt)?,
        );
        for (target, config, counters) in [
            (&owner, queue.config, queue.counters),
            (&shadow, queue.shadow_config(), queue.shadow_counters),
        ] {
            let encoded =
                codec::queue::encode_endpoint(target, &config).map_err(|_| Error::Corrupt)?;
            if encoded.len() > MAX_SCALAR {
                return Err(Error::Limit);
            }
            batch.push_put(keys::queue_config(&self.namespace, target), encoded);
            if counters != QueueCounters::default() {
                batch.push_put(
                    keys::queue_counters(&self.namespace, target),
                    codec::encode(&counters).map_err(|_| Error::Corrupt)?,
                );
            }
        }
        self.store.apply(batch, |reader, key| {
            #[cfg(feature = "namespace-bootstrap-fixture")]
            if key == keys::CLOCK && reader.scope.profile == bootstrap::PROFILE {
                return Ok(Binding::Clock);
            }
            let (owner, target) = location(&reader.scope.namespace, key)?;
            Ok(binding(key, owner, target, queue.generation))
        })?;
        self.queues.insert(owner, queue);
        Ok(())
    }

    /// Last confirmed facts. Discard this handle after an ambiguous write.
    pub fn queue(&self, owner: &EntityPath) -> Option<&Queue> {
        self.queues.get(owner)
    }
}

fn location(expected: &str, key: &[u8]) -> Result<(EntityPath, EntityPath), Error> {
    let (namespace, target) = keys::catalog_entity_parts(key).ok_or(Error::Address)?;
    if namespace.as_str() != expected
        || !matches!(
            key[0],
            TAG_QUEUE_CONFIG | TAG_QUEUE_COUNTERS | TAG_ENTITY_METADATA
        )
    {
        return Err(Error::Address);
    }
    let owner = owner_of(&target)?;
    if key[0] == TAG_ENTITY_METADATA && owner != target {
        return Err(Error::Address);
    }
    Ok((owner, target))
}

fn owner_of(target: &EntityPath) -> Result<EntityPath, Error> {
    let name = target
        .as_str()
        .strip_suffix(DEAD_LETTER_QUEUE_SUFFIX)
        .unwrap_or(target.as_str());
    let owner = EntityPath::new(name).map_err(|_| Error::Address)?;
    primary(&owner).then_some(owner).ok_or(Error::Address)
}

fn binding(key: &[u8], owner: EntityPath, target: EntityPath, generation: u64) -> Binding {
    if key[0] == TAG_ENTITY_METADATA {
        Binding::Catalog
    } else {
        Binding::Queue {
            target: target.as_str().into(),
            owner: owner.as_str().into(),
            generation,
        }
    }
}

fn resolve(reader: &Reader, key: &[u8]) -> Result<Binding, Error> {
    let (owner, target) = location(&reader.scope.namespace, key)?;
    if key[0] == TAG_ENTITY_METADATA {
        return Ok(Binding::Catalog);
    }
    let namespace = NamespaceName::new(&reader.scope.namespace).map_err(|_| Error::Address)?;
    let head = reader
        .catalog(&keys::entity_metadata(&namespace, &owner))?
        .ok_or(Error::Corrupt)?;
    let live = decode_live(&head, Kind::Queue).map_err(|_| Error::Corrupt)?;
    Ok(binding(key, owner, target, live.generation))
}

#[derive(Default)]
struct Pending {
    generation: Option<u64>,
    config: Option<QueueConfig>,
    shadow: Option<QueueConfig>,
    counters: Option<QueueCounters>,
    shadow_counters: Option<QueueCounters>,
}

impl Pending {
    fn checked(&self) -> Result<Queue, Error> {
        let queue = Queue {
            generation: self.generation.ok_or(Error::Corrupt)?,
            config: self.config.ok_or(Error::Corrupt)?,
            counters: self.counters.unwrap_or_default(),
            shadow_counters: self.shadow_counters.unwrap_or_default(),
        };
        queue.validate()?;
        if self.shadow != Some(queue.shadow_config()) {
            return Err(Error::Corrupt);
        }
        Ok(queue)
    }
}

#[derive(Default)]
struct Facts(BTreeMap<EntityPath, Pending>);

impl Facts {
    fn observe(&mut self, key: &[u8], raw: &[u8]) -> Result<(), Error> {
        let (_, target) = keys::catalog_entity_parts(key).ok_or(Error::Address)?;
        let owner = owner_of(&target)?;
        if raw.len() > MAX_SCALAR || (self.0.len() >= MAX_QUEUES && !self.0.contains_key(&owner)) {
            return Err(Error::Limit);
        }
        let shadow = owner != target;
        let pending = self.0.entry(owner).or_default();
        match key[0] {
            TAG_ENTITY_METADATA => {
                pending.generation = Some(
                    decode_live(raw, Kind::Queue)
                        .map_err(|_| Error::Corrupt)?
                        .generation,
                );
            }
            TAG_QUEUE_CONFIG => {
                let config =
                    codec::queue::decode_endpoint(&target, raw).map_err(|_| Error::Corrupt)?;
                if shadow {
                    pending.shadow = Some(config);
                } else {
                    pending.config = Some(config);
                }
            }
            TAG_QUEUE_COUNTERS => {
                let counters: QueueCounters = codec::decode(raw).map_err(|_| Error::Corrupt)?;
                if codec::encode(&counters).map_err(|_| Error::Corrupt)? != raw {
                    return Err(Error::Corrupt);
                }
                if shadow {
                    pending.shadow_counters = Some(counters);
                } else {
                    pending.counters = Some(counters);
                }
            }
            _ => return Err(Error::Address),
        }
        Ok(())
    }

    fn finish(self) -> Result<BTreeMap<EntityPath, Queue>, Error> {
        self.0
            .into_iter()
            .map(|(owner, pending)| Ok((owner, pending.checked()?)))
            .collect()
    }
}

#[cfg(test)]
mod tests;
