use super::*;
use crate::{BrokerError, QueueCapacity, QueueConfigUpdate};

fn open(dir: &Path) -> NamespaceCatalog {
    NamespaceCatalog::reopen(
        dir,
        namespace(),
        GROUP,
        &FixtureKeyOperations(&keys()),
        1,
        &index(),
    )
    .unwrap()
}

fn fresh_catalog(dir: &Path) -> NamespaceCatalog {
    NamespaceCatalog::create(
        dir,
        namespace(),
        GROUP,
        &FixtureKeyOperations(&keys()),
        1,
        &index(),
    )
    .unwrap()
}

fn parent_only() -> QueueConfigUpdate {
    QueueConfigUpdate {
        max_delivery_count: Some(17),
        ..Default::default()
    }
}

fn paired() -> QueueConfigUpdate {
    QueueConfigUpdate {
        lock_duration_millis: Some(4500),
        ..Default::default()
    }
}

fn changed(before: &Entries, after: &Entries) -> Vec<Vec<u8>> {
    assert!(
        before
            .iter()
            .all(|(key, _)| after.iter().any(|(k, _)| k == key))
    );
    after
        .iter()
        .filter(|entry| !before.contains(entry))
        .map(|(key, _)| key.clone())
        .collect()
}

#[test]
fn ordinary_outcomes_and_changed_rows_match_through_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    drop(fresh_catalog(root));
    let machine = StateMachine::new(MemoryStore::default());
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let patch = |update| CommandKind::UpdateQueue { update };
    let invalid = QueueConfigUpdate {
        max_delivery_count: Some(0),
        ..Default::default()
    };
    let immutable = QueueConfigUpdate {
        requires_session: Some(true),
        ..Default::default()
    };
    let finite = QueueConfigUpdate {
        capacity: Some(QueueCapacity::Finite {
            max_size_bytes: 1024 * 1024,
        }),
        ..Default::default()
    };
    for (name, at, kind, writes) in [
        ("orders", 1, create.clone(), 4),
        ("returns", 1, create.clone(), 4),
        ("orders", 2, patch(parent_only()), 2),
        ("orders", 3, patch(paired()), 3),
        ("orders", 40, patch(paired()), 0),
        ("orders", 40, patch(Default::default()), 0),
        ("orders", 40, create.clone(), 0),
        ("missing", 40, patch(paired()), 0),
        ("orders", 40, patch(invalid), 0),
        ("orders", 40, patch(immutable), 0),
        ("orders", 40, patch(finite), 0),
        ("orders/$deadletterqueue", 40, create.clone(), 0),
        ("returns", 2, patch(parent_only()), 0),
        ("new", 2, create, 0),
        ("returns", 3, patch(paired()), 3),
    ] {
        let entity = path(name);
        let issued = Timestamp::from_millis(at);
        let cmd = crate::Command::new(namespace(), entity.clone(), issued, kind.clone());
        let before = image(root).1;
        let mut catalog = open(root);
        let mut expected_keys = Vec::new();
        let expected = machine
            .prepare(&cmd)
            .map_err(|failure| failure.into_broker())
            .map(|(outcome, batch)| {
                for mutation in batch.mutations() {
                    let storage::Mutation::Put { key, .. } = mutation else {
                        panic!()
                    };
                    expected_keys.push(key.clone());
                }
                if !batch.is_empty() {
                    machine.store().apply(batch).unwrap();
                }
                outcome
            });
        let actual = match kind {
            CommandKind::CreateQueue { config } => {
                create_queue(&mut catalog, entity, issued, config)
            }
            CommandKind::UpdateQueue { update } => {
                update_queue(&mut catalog, entity, issued, update)
            }
            _ => unreachable!(),
        }
        .map_err(|error| match error {
            QueueCommandError::Domain(error) => error,
            QueueCommandError::Catalog(error) => panic!("unexpected catalog failure: {error}"),
        });
        assert_eq!(actual, expected);
        assert_eq!(catalog.clock(), machine.last_applied_time().unwrap());
        for name in ["orders", "returns", "missing", "new"] {
            let owner = path(name);
            let queue = catalog.queue(&owner);
            for endpoint in [&owner, &owner.dead_letter_queue().unwrap()] {
                let raw = machine
                    .store()
                    .get(&keys::queue_config(&namespace(), endpoint))
                    .unwrap();
                assert_eq!(
                    raw,
                    queue.map(|q| {
                        let config = if endpoint == &owner {
                            q.config
                        } else {
                            q.shadow_config()
                        };
                        codec::queue::encode(&config).unwrap()
                    })
                );
            }
            if let Some(queue) = queue {
                assert_eq!(queue.generation, 1);
                assert_eq!(queue.counters, QueueCounters::default());
                assert_eq!(queue.shadow_counters, QueueCounters::default());
            }
        }
        drop(catalog);
        let after = image(root).1;
        expected_keys.sort();
        assert_eq!(expected_keys.len(), writes);
        assert_eq!(changed(&before, &after), expected_keys);
        if writes == 0 {
            assert_eq!(before, after);
        }
    }
}

#[test]
fn unsupported_profiles_never_enter_the_closed_catalog() {
    let dir = tempfile::tempdir().unwrap();
    drop(fresh_catalog(dir.path()));
    let before = image(dir.path()).1;
    let mut catalog = open(dir.path());
    for config in [
        QueueConfig {
            requires_session: true,
            ..Default::default()
        },
        QueueConfig {
            requires_duplicate_detection: true,
            ..Default::default()
        },
        QueueConfig {
            capacity: QueueCapacity::Finite {
                max_size_bytes: 1024 * 1024,
            },
            ..Default::default()
        },
    ] {
        assert!(matches!(
            create_queue(
                &mut catalog,
                path("orders"),
                Timestamp::from_millis(40),
                config
            ),
            Err(QueueCommandError::Catalog(Error::Corrupt))
        ));
        assert!(catalog.queue(&path("orders")).is_none());
        assert_eq!(catalog.clock(), Timestamp::UNIX_EPOCH);
    }
    drop(catalog);
    assert_eq!(image(dir.path()).1, before);
}

#[test]
#[ignore = "selected by the queue command cold-restart parent"]
fn writer() {
    observation::enter("bootstrap::commands::writer");
    let mut catalog = fresh_catalog(&root());
    let time = Timestamp::from_millis(50);
    let queue = Queue {
        generation: 9,
        ..drained()
    };
    catalog.insert(path("orders"), queue, time).unwrap();
    create_queue(&mut catalog, path("returns"), time, QueueConfig::default()).unwrap();
    update_queue(&mut catalog, path("orders"), time, parent_only()).unwrap();
    update_queue(
        &mut catalog,
        path("orders"),
        Timestamp::from_millis(60),
        paired(),
    )
    .unwrap();
}

#[test]
#[ignore = "selected by the queue command cold-restart parent"]
fn reader() {
    observation::enter("bootstrap::commands::reader");
    let mut catalog = open(&root());
    let mut expected = drained();
    expected.generation = 9;
    expected.config.max_delivery_count = 17;
    expected.config.lock_duration_millis = 4500;
    assert_eq!(catalog.queue(&path("orders")), Some(&expected));
    assert_eq!(catalog.queue(&path("returns")), Some(&fresh(1)));
    let last_applied = Timestamp::from_millis(60);
    let proposed = Timestamp::from_millis(59);
    assert_eq!(catalog.clock(), last_applied);
    let Err(QueueCommandError::Domain(error)) =
        update_queue(&mut catalog, path("returns"), proposed, paired())
    else {
        panic!()
    };
    assert_eq!(
        error,
        BrokerError::ClockRegression {
            last_applied,
            proposed
        }
    );
    assert_eq!(catalog.clock(), last_applied);
}

#[tokio::test]
async fn commands_reopen_with_later_owner_both_frontiers_and_shared_clock() {
    let dir = tempfile::tempdir().unwrap();
    child(dir.path(), "bootstrap::commands::writer").await;
    let before = image(dir.path()).1;
    child(dir.path(), "bootstrap::commands::reader").await;
    assert_eq!(image(dir.path()).1, before);
}
