use super::*;
use crate::{EntityPath, NamespaceName, QueueConfig, QueueConfigUpdate, Timestamp};
use storage::{MemoryStore, Mutation};

fn command(kind: CommandKind) -> Command {
    Command::new(
        NamespaceName::new("warehouse").unwrap(),
        EntityPath::new("orders").unwrap(),
        Timestamp::from_millis(3),
        kind,
    )
}

fn create() -> Command {
    command(CommandKind::CreateQueue {
        config: QueueConfig::default(),
    })
}

fn update(duration: Option<u64>) -> Command {
    command(CommandKind::UpdateQueue {
        update: QueueConfigUpdate {
            lock_duration_millis: duration,
            ..Default::default()
        },
    })
}

#[test]
fn evaluation_uses_the_ordinary_store_without_publishing() {
    let machine = StateMachine::new(MemoryStore::default());
    let create = create();
    let proposal = DurableProposal::unbound(create.clone());
    let (_, effect) = machine.evaluate_indexed_queue(&proposal).unwrap();
    assert!(matches!(effect.unwrap().change, Change::Create { .. }));
    assert!(machine.store().snapshot().unwrap().entries().is_empty());

    machine.apply(&create).unwrap();
    machine
        .store()
        .apply(WriteBatch::default().put(
            keys::entity_metadata(&create.namespace, &create.entity),
            head(17).unwrap(),
        ))
        .unwrap();
    let before = machine.store().snapshot().unwrap();
    assert_eq!(
        machine.evaluate_indexed_queue(&proposal),
        Ok((
            IndexedApplyOutcome::Refused(BrokerError::QueueAlreadyExists),
            None
        ))
    );
    let change = DurableProposal::unbound(update(Some(4500)));
    let (_, effect) = machine.evaluate_indexed_queue(&change).unwrap();
    let effect = effect.unwrap();
    assert_eq!(effect.generation, 17);
    assert!(matches!(
        effect.change,
        Change::Update {
            changed_shadow: Some(_),
            ..
        }
    ));
    #[cfg(feature = "namespace-queue-commands-fixture")]
    assert_eq!(
        machine.evaluate_standalone_queue(change.command()),
        Ok((CommandOutcome::QueueUpdated, Some(effect)))
    );
    assert_eq!(machine.store().snapshot().unwrap(), before);
}

#[test]
fn unsupported_result_is_a_hard_indexed_error() {
    // Exercise the result guard independently of the original classifier.
    let machine = StateMachine::new(MemoryStore::default());
    let original = DurableProposal::unbound(command(CommandKind::CreateQueue {
        config: QueueConfig {
            requires_session: true,
            ..Default::default()
        },
    }));
    assert_eq!(
        machine.evaluate_indexed_queue(&original),
        Err(IndexedApplyError::Corrupt {
            detail: "unsupported resulting queue profile"
        })
    );
    assert!(machine.store().snapshot().unwrap().entries().is_empty());
}

#[test]
fn reject_effects_outside_the_typed_create_batch() {
    let machine = StateMachine::new(MemoryStore::default());
    let command = create();
    let (outcome, batch) = machine.prepare(&command).unwrap();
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
        assert_eq!(
            machine.checked_queue_effect(&command, &outcome, changed),
            Err(BrokerError::EntityMetadataCorrupt)
        );
    }
    for changed in [
        WriteBatch::default(),
        batch
            .clone()
            .delete(keys::queue_counters(&command.namespace, &command.entity)),
        batch.put(keys::clock(), codec::encode(&command.issued_at).unwrap()),
    ] {
        assert_eq!(
            machine.checked_queue_effect(&command, &outcome, changed),
            Err(BrokerError::EntityMetadataCorrupt)
        );
    }
}

#[test]
fn reject_missing_reordered_unrelated_and_spurious_update_writes() {
    let machine = StateMachine::new(MemoryStore::default());
    machine.apply(&create()).unwrap();
    let command = update(Some(4500));
    let (outcome, batch) = machine.prepare(&command).unwrap();
    let mut reversed = WriteBatch::default();
    for mutation in batch.mutations().iter().rev() {
        let Mutation::Put { key, value } = mutation else {
            panic!()
        };
        reversed.push_put(key.clone(), value.clone());
    }
    let (_, unrelated) = machine.prepare(&update(Some(4600))).unwrap();
    for changed in [
        WriteBatch::default(),
        reversed,
        unrelated,
        batch.clone().delete(keys::clock()),
    ] {
        assert_eq!(
            machine.checked_queue_effect(&command, &outcome, changed),
            Err(BrokerError::EntityMetadataCorrupt)
        );
    }
    assert_eq!(
        machine.checked_queue_effect(&update(None), &outcome, batch),
        Err(BrokerError::EntityMetadataCorrupt)
    );
}
