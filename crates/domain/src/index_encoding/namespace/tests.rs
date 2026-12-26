use super::*;
use crate::{Command, CommandKind, CommandOutcome, ReceiveMode, StateMachine, Timestamp};
use crate::{EntityPath, NamespaceName, QueueConfig, QueueCounters, codec, keys};
use std::{collections::BTreeMap, path::Path};
use storage::encryption::Error;
use storage::{
    MemoryStore, StateStore,
    encryption::{FixtureKeyOperations, WrappingKey},
};

mod cold;

const GROUP: [u8; 32] = [9; 32];

fn namespace() -> NamespaceName {
    NamespaceName::new("warehouse").unwrap()
}

fn path(value: &str) -> EntityPath {
    EntityPath::new(value).unwrap()
}

fn keys() -> BTreeMap<u64, WrappingKey> {
    BTreeMap::from([(1, WrappingKey::test_key(1, &[7; 32]).unwrap())])
}

fn create(root: &Path) -> QueueCatalog {
    QueueCatalog::create(root, namespace(), GROUP, &FixtureKeyOperations(&keys()), 1).unwrap()
}

fn reopen(root: &Path) -> Result<QueueCatalog, Error> {
    QueueCatalog::reopen(root, namespace(), GROUP, &FixtureKeyOperations(&keys()), 1)
}

fn fresh(generation: u64) -> Queue {
    Queue {
        generation,
        config: QueueConfig::default(),
        counters: QueueCounters::default(),
        shadow_counters: QueueCounters::default(),
    }
}

// Project the actual allocation frontiers after completing a dead-letter
// delivery. Only typed scalar facts enter the protected fixture.
fn drained() -> Queue {
    let machine = StateMachine::new(MemoryStore::default());
    let ns = namespace();
    let owner = path("orders");
    let dlq = owner.dead_letter_queue().unwrap();
    let apply = |target: &EntityPath, ms, kind| {
        machine
            .apply(&Command::new(
                ns.clone(),
                target.clone(),
                Timestamp::from_millis(ms),
                kind,
            ))
            .unwrap()
    };
    let config = QueueConfig {
        dead_lettering_on_message_expiration: false,
        ..QueueConfig::default()
    };
    apply(&owner, 1, CommandKind::CreateQueue { config });
    let CommandOutcome::Sent { sequence } = apply(
        &owner,
        2,
        CommandKind::Send {
            message_id: "once".into(),
            body: vec![],
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    ) else {
        panic!()
    };
    let receive = |target, ms| {
        let CommandOutcome::Received(Some(delivery)) = apply(
            target,
            ms,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
        ) else {
            panic!()
        };
        delivery.lock.unwrap().token
    };
    apply(
        &owner,
        4,
        CommandKind::DeadLetter {
            sequence,
            lock_token: receive(&owner, 3),
            reason: "test".into(),
            description: "test".into(),
            replacement_envelope: None,
        },
    );
    apply(
        &dlq,
        6,
        CommandKind::Complete {
            sequence,
            lock_token: receive(&dlq, 5),
        },
    );
    let counters = |entity| {
        assert!(machine.message(&ns, entity, sequence).unwrap().is_none());
        let raw = machine
            .store()
            .get(&keys::queue_counters(&ns, entity))
            .unwrap()
            .unwrap();
        codec::decode(&raw).unwrap()
    };
    let queue = Queue {
        generation: machine.bind_entity(&ns, &owner).unwrap().generation(),
        config,
        counters: counters(&owner),
        shadow_counters: counters(&dlq),
    };
    let head = machine
        .store()
        .get(&keys::entity_metadata(&ns, &owner))
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::machine::decode_catalog_owner(&head, crate::EntityBindingKind::Queue).unwrap(),
        queue.generation
    );
    for (entity, profile) in [(&owner, queue.config), (&dlq, queue.shadow_config())] {
        let raw = machine
            .store()
            .get(&keys::queue_config(&ns, entity))
            .unwrap()
            .unwrap();
        assert_eq!(
            codec::queue::decode_endpoint(entity, &raw).unwrap(),
            profile
        );
    }
    assert_eq!(
        queue.counters,
        QueueCounters {
            next_sequence: 2,
            next_lock_token: 2
        }
    );
    assert_eq!(
        queue.shadow_counters,
        QueueCounters {
            next_sequence: 1,
            next_lock_token: 2
        }
    );
    queue
}

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn database(root: &Path) -> fjall::Database {
    fjall::Database::recover(fjall::Database::builder(root).into_config()).unwrap()
}

fn image(root: &Path) -> (Entries, Entries) {
    let db = database(root);
    let rows = |name: &str| {
        db.keyspace(name, fjall::KeyspaceCreateOptions::default)
            .unwrap()
            .iter()
            .map(|row| {
                let (key, value) = row.into_inner().unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    };
    (rows("meta"), rows("records"))
}

fn refused(root: &Path) {
    let before = image(root);
    assert!(reopen(root).is_err());
    assert_eq!(image(root), before);
}

fn seed_pair(root: &Path, queue: Queue) {
    let mut catalog = create(root);
    catalog.insert(path("first"), fresh(1)).unwrap();
    catalog.insert(path("last"), queue).unwrap();
}

#[test]
fn rejects_missing_companions_and_foreign_or_unsupported_locations() {
    let ns = namespace();
    let owner = path("last");
    let dlq = owner.dead_letter_queue().unwrap();
    for missing in [
        keys::entity_metadata(&ns, &owner),
        keys::queue_config(&ns, &owner),
        keys::queue_config(&ns, &dlq),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut queue = fresh(8);
        queue.counters.next_sequence = 5;
        queue.shadow_counters.next_lock_token = 3;
        seed_pair(dir.path(), queue);
        edit_record(dir.path(), missing, None);
        refused(dir.path());
    }
    for key in [
        keys::entity_metadata(&ns, &dlq),
        keys::topic_config(&ns, &owner),
        keys::session(&ns, &owner, &crate::SessionId::new("excluded").unwrap()),
        keys::queue_config(&NamespaceName::new("other").unwrap(), &owner),
        keys::clock(),
        keys::duplicate_id(&ns, &owner, "excluded"),
        keys::message(&ns, &owner, crate::SequenceNumber::new(1)),
        [keys::queue_config(&ns, &owner), vec![0]].concat(),
        super::super::store::F2.to_vec(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        seed_pair(dir.path(), fresh(8));
        let frame = image(dir.path()).1.pop().unwrap().1;
        edit_record(dir.path(), key, Some(frame));
        refused(dir.path());
    }
}

#[test]
fn a_late_conflicting_owner_or_invalid_seed_never_replaces_an_existing_pair() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut catalog = create(root);
    let owner = path("first");
    catalog.insert(owner.clone(), fresh(3)).unwrap();
    assert!(catalog.insert(owner.clone(), fresh(4)).is_err());
    assert!(
        catalog
            .insert(owner.dead_letter_queue().unwrap(), fresh(3))
            .is_err()
    );
    assert!(catalog.insert(path("second"), fresh(0)).is_err());
    drop(catalog);
    let mut reopened = reopen(root).unwrap();
    assert!(reopened.queue(&path("second")).is_none());
    assert_eq!(reopened.queue(&owner), Some(&fresh(3)));
    reopened.insert(path("second"), fresh(4)).unwrap();
    drop(reopened);
    assert_eq!(
        reopen(root).unwrap().queue(&path("second")),
        Some(&fresh(4))
    );
}

fn edit_record(root: &Path, key: Vec<u8>, value: Option<Vec<u8>>) {
    let db = database(root);
    let records = db
        .keyspace("records", fjall::KeyspaceCreateOptions::default)
        .unwrap();
    if let Some(value) = value {
        records.insert(key, value).unwrap();
    } else {
        records.remove(key).unwrap();
    }
    db.persist(fjall::PersistMode::SyncAll).unwrap();
}
