//! Ordinary preparation over the points implied by a closed scalar profile.

use std::collections::BTreeMap;

use domain_scalars::head::{Kind, Record};
use storage::{Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

use super::{Change, Effect, supported};
use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, EntityPath, QueueConfig, StateMachine,
    Timestamp, capacity_fence, codec, keys,
    retained_accounting::{CapacityOwner, keys::usage},
};
use crate::{DurableProposal, IndexedApplyError, IndexedApplyOutcome, indexed};

#[cfg(feature = "namespace-queue-commands-fixture")]
pub(crate) fn prepare_standalone(
    command: &Command,
    owner: &EntityPath,
    current: Option<Selected>,
    clock: Timestamp,
) -> Result<(CommandOutcome, Option<Effect>), BrokerError> {
    let view = Projection::new(command, owner, current, Some(clock))?;
    let (outcome, batch) = StateMachine::new(view)
        .prepare(command)
        .map_err(|failure| failure.into_broker())?;
    let effect = checked_effect(command, current.as_ref(), &outcome, batch)?;
    Ok((outcome, effect))
}

fn head(generation: u64) -> Result<Value, BrokerError> {
    Ok(codec::encode(&Record {
        generation,
        kind: Kind::Queue,
        retired: false,
    })?)
}

// Config commands never read or rewrite counters. Leave both optional rows
// in the source, including the distinction between absent and explicit defaults.
#[derive(Clone, Copy)]
pub(crate) struct Selected {
    pub(crate) generation: u64,
    pub(crate) config: QueueConfig,
}

// Keep the read projection and ordinary batch local. Projection and effect
// validation failures must never enter the deterministic refusal classifier.
pub(super) fn prepare_indexed(
    proposal: &DurableProposal,
    current: Option<Selected>,
    clock: Option<Timestamp>,
) -> Result<(IndexedApplyOutcome, Option<Effect>), IndexedApplyError> {
    let command = proposal.command();
    let view = Projection::new(command, &command.entity, current, clock)
        .map_err(IndexedApplyError::Domain)?;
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
    if let Some(Effect {
        change: Change::Create { parent, .. } | Change::Update { parent, .. },
        ..
    }) = &effect
        && (!supported(parent) || parent.validate().is_err())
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
) -> Result<Option<Effect>, BrokerError> {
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
    let change = if current.is_some() {
        Change::Update {
            parent: config,
            changed_shadow: changed_shadow.then_some(shadow),
        }
    } else {
        Change::Create {
            parent: config,
            shadow,
        }
    };
    Ok(Some(Effect {
        owner: owner.clone(),
        generation: current.map_or(1, |queue| queue.generation),
        change,
        clock: command.issued_at,
    }))
}

#[derive(Clone)]
struct Projection {
    points: BTreeMap<Key, Option<Value>>,
    endpoints: Option<[Key; 2]>,
}

impl Projection {
    fn new(
        command: &Command,
        owner: &EntityPath,
        selected: Option<Selected>,
        clock: Option<Timestamp>,
    ) -> Result<Self, BrokerError> {
        let ns = &command.namespace;
        let mut points = BTreeMap::new();
        let queue = selected.as_ref();
        if let Some(clock) = clock {
            points.insert(keys::clock(), Some(codec::encode(&clock)?));
        }
        let generation = queue.map_or(1, |q| q.generation);
        let Ok(probe) = CapacityOwner::new(ns.clone(), owner.clone(), generation) else {
            // Reserved shapes have no capacity owner. The handler rejects them.
            return Ok(Self {
                points,
                endpoints: None,
            });
        };
        let shadow = probe.shadow();
        let parent_key = keys::queue_config(ns, owner);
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
            keys::entity_metadata(ns, owner),
            queue.map(|q| head(q.generation)).transpose()?,
        );
        for key in [
            keys::topic_config(ns, owner),
            keys::topic_config(ns, shadow),
            keys::entity_metadata(ns, shadow),
            keys::entity_retirement(ns, owner),
            usage(&probe),
        ] {
            points.insert(key, None);
        }
        Ok(Self {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NamespaceName;

    #[test]
    fn unexpected_projection_read_is_a_hard_failure() {
        let proposal = DurableProposal::unbound(Command::new(
            NamespaceName::new("warehouse").unwrap(),
            EntityPath::new("orders").unwrap(),
            Timestamp::from_millis(1),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ));
        // Deliberately omit Clock for an unbound original.
        assert_eq!(
            prepare_indexed(&proposal, None, None),
            Err(IndexedApplyError::Domain(
                BrokerError::Storage(unexpected())
            ))
        );
    }

    #[test]
    fn only_selected_points_and_exact_key_only_capacity_probes_are_admitted() {
        let ns = NamespaceName::new("warehouse").unwrap();
        let owner = EntityPath::new("orders").unwrap();
        let probe = CapacityOwner::new(ns.clone(), owner.clone(), 7).unwrap();
        let time = Timestamp::from_millis(123);
        let queue = Selected {
            generation: 7,
            config: QueueConfig::default(),
        };
        let other = EntityPath::new("orders2").unwrap();
        let command = Command::new(
            ns.clone(),
            owner.clone(),
            time,
            CommandKind::UpdateQueue {
                update: Default::default(),
            },
        );
        let view = Projection::new(&command, &owner, Some(queue), Some(time)).unwrap();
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
