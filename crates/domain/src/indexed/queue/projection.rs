//! Ordinary preparation over the points implied by a closed scalar profile.

use std::collections::BTreeMap;

use storage::{Key, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

#[cfg(feature = "namespace-queue-commands-fixture")]
use super::Effect;
use super::head;
use crate::{
    BrokerError, Command, EntityPath, QueueConfig, Timestamp, capacity_fence, codec, keys,
    retained_accounting::{CapacityOwner, keys::usage},
};
#[cfg(feature = "namespace-queue-commands-fixture")]
use crate::{CommandOutcome, StateMachine};

#[cfg(feature = "namespace-queue-commands-fixture")]
pub(crate) fn prepare_standalone(
    command: &Command,
    owner: &EntityPath,
    current: Option<Selected>,
    clock: Timestamp,
) -> Result<(CommandOutcome, Option<Effect>), BrokerError> {
    let view = Projection::new(command, owner, current, Some(clock))?;
    StateMachine::new(view).evaluate_standalone_queue(command)
}

// Config commands never read or rewrite counters. Leave both optional rows
// in the source, including the distinction between absent and explicit defaults.
#[derive(Clone, Copy)]
pub(crate) struct Selected {
    pub(crate) generation: u64,
    pub(crate) config: QueueConfig,
}

#[derive(Clone)]
pub(super) struct Projection {
    points: BTreeMap<Key, Option<Value>>,
    endpoints: Option<[Key; 2]>,
}

impl Projection {
    pub(super) fn new(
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
    use crate::{CommandKind, DurableProposal, IndexedApplyError, NamespaceName, StateMachine};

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
        let command = proposal.command();
        let view = Projection::new(command, &command.entity, None, None).unwrap();
        assert_eq!(
            StateMachine::new(view).evaluate_indexed_queue(&proposal),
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
}
