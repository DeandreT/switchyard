//! Only standalone commands borrow the catalog mutably for publication.
//! Only the closed scalar profile proves absence of all other row families.

use std::collections::BTreeMap;

use domain_scalars::head::{Kind, Record};
use storage::{Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

#[cfg(feature = "namespace-queue-commands-fixture")]
use super::{NamespaceCatalog, Queue};
#[cfg(feature = "namespace-queue-commands-fixture")]
use crate::QueueConfigUpdate;
use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DEAD_LETTER_QUEUE_SUFFIX, EntityPath,
    QueueConfig, StateMachine, Timestamp, capacity_fence, codec, keys,
    retained_accounting::{CapacityOwner, keys::usage},
};
use crate::{
    DurableProposal, DurableProposalAuthority, IndexedApplyError, IndexedApplyOutcome, indexed,
};

#[cfg(feature = "namespace-queue-commands-fixture")]
#[derive(Debug, thiserror::Error)]
pub enum QueueCommandError {
    #[error(transparent)]
    Domain(#[from] BrokerError),
    #[error(transparent)]
    Catalog(#[from] storage::encryption::Error),
}

#[cfg(feature = "namespace-queue-commands-fixture")]
pub fn create_queue(
    catalog: &mut NamespaceCatalog,
    owner: EntityPath,
    issued_at: Timestamp,
    config: QueueConfig,
) -> Result<CommandOutcome, QueueCommandError> {
    apply(
        catalog,
        owner,
        issued_at,
        CommandKind::CreateQueue { config },
    )
}

#[cfg(feature = "namespace-queue-commands-fixture")]
pub fn update_queue(
    catalog: &mut NamespaceCatalog,
    owner: EntityPath,
    issued_at: Timestamp,
    update: QueueConfigUpdate,
) -> Result<CommandOutcome, QueueCommandError> {
    apply(
        catalog,
        owner,
        issued_at,
        CommandKind::UpdateQueue { update },
    )
}

#[cfg(feature = "namespace-queue-commands-fixture")]
fn apply(
    catalog: &mut NamespaceCatalog,
    owner: EntityPath,
    issued_at: Timestamp,
    kind: CommandKind,
) -> Result<CommandOutcome, QueueCommandError> {
    let command = Command::new(
        catalog.writable_namespace()?.clone(),
        owner,
        issued_at,
        kind,
    );
    let source = Source::Standalone(catalog);
    let view = Projection::new(&source, &command, None)?;
    let current = view.current;
    let (outcome, batch) = StateMachine::new(view)
        .prepare(&command)
        .map_err(|failure| failure.into_broker())?;
    let Some(effect) = checked_effect(&command, current.as_ref(), &outcome, batch)? else {
        return Ok(outcome);
    };
    if current.is_some() {
        catalog.replace_config(
            &effect.owner,
            effect.generation,
            effect.parent,
            effect.clock,
        )?;
    } else {
        catalog.insert(
            effect.owner,
            Queue {
                generation: effect.generation,
                config: effect.parent,
                counters: Default::default(),
                shadow_counters: Default::default(),
            },
            effect.clock,
        )?;
    }
    Ok(outcome)
}

fn head(generation: u64) -> Result<Value, BrokerError> {
    Ok(codec::encode(&Record {
        generation,
        kind: Kind::Queue,
        retired: false,
    })?)
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct QueueEffect {
    pub(crate) owner: EntityPath,
    pub(crate) generation: u64,
    pub(crate) parent: QueueConfig,
    pub(crate) shadow: Option<QueueConfig>,
    pub(crate) clock: Timestamp,
}

// Config commands never read or rewrite counters. Leave both optional rows
// in the source, including the distinction between absent and explicit defaults.
#[derive(Clone, Copy)]
struct Selected {
    generation: u64,
    config: QueueConfig,
}

pub(crate) enum Source<'a> {
    #[cfg(feature = "namespace-queue-commands-fixture")]
    Standalone(&'a NamespaceCatalog),
    #[cfg(feature = "namespace-voter-decisions-fixture")]
    Voter(&'a storage::encryption::catalog::voter::Catalog),
}

impl Source<'_> {
    fn select(&self, owner: &EntityPath) -> Option<Selected> {
        match self {
            #[cfg(feature = "namespace-queue-commands-fixture")]
            Self::Standalone(c) => c.queue(owner).map(|q| Selected {
                generation: q.generation,
                config: q.config,
            }),
            #[cfg(feature = "namespace-voter-decisions-fixture")]
            Self::Voter(c) => c.queues().get(owner).map(|q| Selected {
                generation: q.generation,
                config: q.config,
            }),
        }
    }

    fn clock(&self) -> Timestamp {
        match self {
            #[cfg(feature = "namespace-queue-commands-fixture")]
            Self::Standalone(c) => c.clock(),
            #[cfg(feature = "namespace-voter-decisions-fixture")]
            Self::Voter(c) => c.clock(),
        }
    }
}

pub(crate) fn supported(config: &QueueConfig) -> bool {
    !config.requires_session && !config.requires_duplicate_detection && !config.capacity.is_finite()
}

// Keep the read projection and ordinary batch local. Projection and effect
// validation failures must never enter the deterministic refusal classifier.
pub(crate) fn prepare_indexed(
    catalog: &Source<'_>,
    proposal: &DurableProposal,
) -> Result<(IndexedApplyOutcome, Option<QueueEffect>), IndexedApplyError> {
    let command = proposal.command();
    let binding = match proposal.authority() {
        DurableProposalAuthority::Unbound => None,
        DurableProposalAuthority::Bound(binding) => Some(binding),
    };
    let view = Projection::new(catalog, command, binding).map_err(IndexedApplyError::Domain)?;
    let current = view.current;
    let (outcome, batch) = indexed::decide(
        &command.kind,
        indexed::prepare_durable(&StateMachine::new(view), proposal),
    )?;
    let effect = match &outcome {
        IndexedApplyOutcome::Applied(result) => {
            checked_effect(command, current.as_ref(), result, batch)
                .map_err(IndexedApplyError::Domain)?
        }
        IndexedApplyOutcome::Refused(_) => None,
        IndexedApplyOutcome::AlreadyApplied => unreachable!("retry precedes preparation"),
    };
    if effect
        .as_ref()
        .is_some_and(|e| !supported(&e.parent) || e.parent.validate().is_err())
    {
        return Err(IndexedApplyError::Corrupt {
            detail: "unsupported resulting queue profile",
        });
    }
    Ok((outcome, effect))
}

// Take the patched parent from ordinary preparation. Require the entire batch
// to be representable by the typed writer, including exact order and Clock.
fn checked_effect(
    command: &Command,
    current: Option<&Selected>,
    outcome: &CommandOutcome,
    batch: WriteBatch,
) -> Result<Option<QueueEffect>, BrokerError> {
    let ns = &command.namespace;
    let owner = &command.entity;
    let mut expected = WriteBatch::default();
    let config = match (&command.kind, current, outcome) {
        (CommandKind::CreateQueue { config }, None, CommandOutcome::QueueCreated) => {
            expected.push_put(keys::entity_metadata(ns, owner), head(1)?);
            *config
        }
        (CommandKind::UpdateQueue { .. }, Some(queue), CommandOutcome::QueueUpdated) => {
            let Some(first) = batch.mutations().first() else {
                return Ok(None);
            };
            let Mutation::Put { value, .. } = first else {
                return Err(BrokerError::EntityMetadataCorrupt);
            };
            let config = codec::queue::decode(value)?;
            if config == queue.config {
                return Err(BrokerError::EntityMetadataCorrupt);
            }
            config
        }
        _ => return Err(BrokerError::EntityMetadataCorrupt),
    };
    expected.push_put(
        keys::queue_config(ns, owner),
        codec::queue::encode(&config)?,
    );
    let shadow = config.dead_letter_shadow();
    let changed_shadow = current.is_none_or(|queue| queue.config.dead_letter_shadow() != shadow);
    if changed_shadow {
        expected.push_put(
            keys::queue_config(ns, &owner.dead_letter_queue()?),
            codec::queue::encode(&shadow)?,
        );
    }
    expected.push_put(keys::clock(), codec::encode(&command.issued_at)?);
    if batch != expected {
        return Err(BrokerError::EntityMetadataCorrupt);
    }
    Ok(Some(QueueEffect {
        owner: owner.clone(),
        generation: current.map_or(1, |queue| queue.generation),
        parent: config,
        shadow: changed_shadow.then_some(shadow),
        clock: command.issued_at,
    }))
}

#[derive(Clone)]
struct Projection {
    current: Option<Selected>,
    points: BTreeMap<Key, Option<Value>>,
    endpoints: Option<[Key; 2]>,
}

impl Projection {
    fn new(
        catalog: &Source<'_>,
        command: &Command,
        binding: Option<&crate::EntityBinding>,
    ) -> Result<Self, BrokerError> {
        let ns = &command.namespace;
        let mut points = BTreeMap::new();
        // A reserved DLQ command still preflights its parent before rejection.
        let entity = &command.entity;
        let owner = entity
            .as_str()
            .strip_suffix(DEAD_LETTER_QUEUE_SUFFIX)
            .and_then(|path| EntityPath::new(path).ok())
            .unwrap_or_else(|| entity.clone());
        let selected = catalog.select(&owner);
        let queue = selected.as_ref();
        // Leave Clock inaccessible on a missing or mismatched head. prepare_bound
        // alone decides whether the retained authority is stale or corrupt.
        if binding.is_none_or(|b| queue.is_some_and(|q| q.generation == b.generation())) {
            points.insert(keys::clock(), Some(codec::encode(&catalog.clock())?));
        }
        let generation = queue.map_or(1, |q| q.generation);
        let Ok(probe) = CapacityOwner::new(ns.clone(), owner.clone(), generation) else {
            // Reserved shapes have no capacity owner. The handler rejects them.
            return Ok(Self {
                current: selected,
                points,
                endpoints: None,
            });
        };
        let shadow = probe.shadow();
        let parent_key = keys::queue_config(ns, &owner);
        let shadow_key = keys::queue_config(ns, shadow);
        points.insert(
            parent_key.clone(),
            queue.map(|q| codec::queue::encode(&q.config)).transpose()?,
        );
        points.insert(
            shadow_key.clone(),
            queue
                .map(|q| codec::queue::encode(&q.config.dead_letter_shadow()))
                .transpose()?,
        );
        points.insert(
            keys::entity_metadata(ns, &owner),
            queue.map(|q| head(q.generation)).transpose()?,
        );
        for key in [
            keys::topic_config(ns, &owner),
            keys::topic_config(ns, shadow),
            keys::entity_metadata(ns, shadow),
            keys::entity_retirement(ns, &owner),
            usage(&probe),
        ] {
            points.insert(key, None);
        }
        Ok(Self {
            current: selected,
            points,
            endpoints: Some([parent_key, shadow_key]),
        })
    }
}

fn unexpected() -> StorageError {
    StorageError::Backend {
        operation: "prepare protected queue command",
        detail: "access outside the selected catalog projection".into(),
    }
}

impl StateStore for Projection {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.points.get(key).cloned().ok_or_else(unexpected)
    }

    fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        if limit == 1
            && let [capacity_fence::DATA_TAG, 2..=13, scope @ ..] = prefix
            && let Some(endpoints) = &self.endpoints
            && endpoints.iter().any(|key| &key[1..] == scope)
        {
            return Ok(Vec::new());
        }
        Err(unexpected())
    }

    fn scan_from(&self, _: &[u8], _: &[u8], _: usize) -> Result<Vec<(Key, Value)>, StorageError> {
        Err(unexpected())
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(unexpected())
    }

    fn apply(&self, _: WriteBatch) -> Result<(), StorageError> {
        Err(unexpected())
    }
}

#[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
mod tests {
    use super::*;
    use crate::NamespaceName;
    use crate::index_encoding::namespace::GroupIndexSecret;
    use storage::encryption::{FixtureKeyOperations, WrappingKey};

    #[test]
    fn only_selected_points_and_exact_key_only_capacity_probes_are_admitted() {
        let dir = tempfile::tempdir().unwrap();
        let ns = NamespaceName::new("warehouse").unwrap();
        let owner = EntityPath::new("orders").unwrap();
        let probe = CapacityOwner::new(ns.clone(), owner.clone(), 7).unwrap();
        let time = Timestamp::from_millis(123);
        let keys = BTreeMap::from([(1, WrappingKey::test_key(1, &[7; 32]).unwrap())]);
        let mut catalog = NamespaceCatalog::create(
            dir.path(),
            ns.clone(),
            [9; 32],
            &FixtureKeyOperations(&keys),
            1,
            &GroupIndexSecret::from_key_material(11, &[42; 32]).unwrap(),
        )
        .unwrap();
        let queue = Queue {
            generation: 7,
            config: QueueConfig::default(),
            counters: Default::default(),
            shadow_counters: Default::default(),
        };
        catalog.insert(owner.clone(), queue, time).unwrap();
        let other = EntityPath::new("orders2").unwrap();
        catalog.insert(other.clone(), queue, time).unwrap();
        let command = Command::new(
            ns.clone(),
            owner.clone(),
            time,
            CommandKind::UpdateQueue {
                update: Default::default(),
            },
        );
        let view = Projection::new(&Source::Standalone(&catalog), &command, None).unwrap();
        assert_eq!(
            view.get(&keys::clock()).unwrap(),
            Some(codec::encode(&time).unwrap())
        );
        assert_eq!(
            view.get(&keys::entity_metadata(&ns, &owner)).unwrap(),
            Some(head(7).unwrap())
        );
        for key in [
            keys::topic_config(&ns, &owner),
            keys::topic_config(&ns, probe.shadow()),
            keys::entity_metadata(&ns, probe.shadow()),
            keys::entity_retirement(&ns, &owner),
            usage(&probe),
        ] {
            assert_eq!(view.get(&key).unwrap(), None);
        }
        for key in [
            keys::queue_counters(&ns, &owner),
            keys::queue_config(&ns, &other),
            keys::entity_retirement(&ns, probe.shadow()),
            keys::queue_config(&NamespaceName::new("other").unwrap(), &owner),
        ] {
            assert!(view.get(&key).is_err());
        }
        for endpoint in [&owner, probe.shadow()] {
            for tag in 2..=13 {
                let mut prefix = vec![0x13, tag];
                prefix.extend_from_slice(&keys::queue_config(&ns, endpoint)[1..]);
                assert!(view.scan_keys(&prefix, 1).unwrap().is_empty());
                assert!(view.scan_keys(&prefix, 0).is_err());
                assert!(view.scan_keys(&prefix, 2).is_err());
                assert!(view.scan_prefix(&prefix, 1).is_err());
                assert!(view.get(&prefix).is_err());
                for invalid in [1, 14] {
                    prefix[1] = invalid;
                    assert!(view.scan_keys(&prefix, 1).is_err());
                }
                prefix[1] = tag;
                prefix.push(0);
                assert!(view.scan_keys(&prefix, 1).is_err());
                prefix.truncate(prefix.len() - 2);
                assert!(view.scan_keys(&prefix, 1).is_err());
            }
        }
        assert!(view.scan_keys(&[0x13, 2], 1).is_err());
        assert!(view.snapshot().is_err());
        assert!(view.apply(WriteBatch::default()).is_err());
    }

    #[test]
    fn reject_effects_outside_the_typed_create_batch() {
        let ns = NamespaceName::new("warehouse").unwrap();
        let owner = EntityPath::new("orders").unwrap();
        let command = Command::new(
            ns.clone(),
            owner.clone(),
            Timestamp::from_millis(3),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        );
        let (outcome, batch) = StateMachine::new(storage::MemoryStore::default())
            .prepare(&command)
            .unwrap();
        for index in 0..batch.mutations().len() {
            let mut changed = WriteBatch::default();
            for (i, mutation) in batch.mutations().iter().enumerate() {
                let Mutation::Put { key, value } = mutation else {
                    panic!()
                };
                let mut value = value.clone();
                if i == index {
                    value.push(0);
                }
                changed.push_put(key.clone(), value);
            }
            assert!(checked_effect(&command, None, &outcome, changed).is_err());
        }
        for changed in [
            WriteBatch::default(),
            batch.clone().delete(keys::queue_counters(&ns, &owner)),
            batch.put(keys::clock(), codec::encode(&command.issued_at).unwrap()),
        ] {
            assert!(checked_effect(&command, None, &outcome, changed).is_err());
        }
    }
}
