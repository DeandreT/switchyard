use super::super::tests::{image, keys as fixture_keys};
use super::*;
use crate::encryption::FixtureKeyOperations;

fn queue() -> Queue {
    Queue {
        generation: 8,
        config: QueueConfig::default(),
        counters: QueueCounters::default(),
        shadow_counters: QueueCounters::default(),
    }
}

fn namespace() -> NamespaceName {
    NamespaceName::new("warehouse").unwrap()
}

fn owner() -> EntityPath {
    EntityPath::new("last").unwrap()
}

fn create(path: &Path) -> QueueCatalog {
    QueueCatalog::create(
        path,
        namespace(),
        [9; 32],
        &FixtureKeyOperations(&fixture_keys()),
        1,
    )
    .unwrap()
}

// Only this private unit test can replace a previously authenticated scalar.
fn rejects_replacement(key: Vec<u8>, value: Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut catalog = create(path);
    catalog
        .insert(EntityPath::new("first").unwrap(), queue())
        .unwrap();
    catalog.insert(owner(), queue()).unwrap();
    catalog
        .store
        .apply(WriteBatch::default().put(key, value), resolve)
        .unwrap();
    drop(catalog);
    let before = image(path);
    assert!(
        QueueCatalog::reopen(
            path,
            namespace(),
            [9; 32],
            &FixtureKeyOperations(&fixture_keys()),
            1
        )
        .is_err()
    );
    assert_eq!(image(path), before);
}

#[test]
fn rejects_stale_retired_wrong_kind_and_noncanonical_heads() {
    for raw in [
        vec![1, 7, 0, 0],
        vec![1, 0, 0, 0],
        vec![1, 8, 0, 1],
        vec![1, 8, 1, 0],
        vec![1, 8, 0, 0, 0],
        vec![1, 136, 0, 0, 0],
    ] {
        rejects_replacement(keys::entity_metadata(&namespace(), &owner()), raw);
    }
}

#[test]
fn rejects_bad_profiles_on_both_write_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut catalog = create(dir.path());
    for config in [
        QueueConfig {
            requires_session: true,
            ..QueueConfig::default()
        },
        QueueConfig {
            requires_duplicate_detection: true,
            ..QueueConfig::default()
        },
        QueueConfig {
            max_delivery_count: 0,
            ..QueueConfig::default()
        },
        QueueConfig {
            capacity: domain_scalars::QueueCapacity::Finite {
                max_size_bytes: 1 << 20,
            },
            ..QueueConfig::default()
        },
    ] {
        assert!(
            catalog
                .insert(owner(), Queue { config, ..queue() })
                .is_err()
        );
        rejects_replacement(
            keys::queue_config(&namespace(), &owner()),
            codec::queue::encode(&config).unwrap(),
        );
    }
    catalog.insert(owner(), queue()).unwrap();
    let shadow = owner().dead_letter_queue().unwrap();
    rejects_replacement(
        keys::queue_config(&namespace(), &shadow),
        codec::queue::encode(&queue().config).unwrap(),
    );
    let mut trailing = codec::queue::encode(&queue().config).unwrap();
    trailing.push(0);
    rejects_replacement(keys::queue_config(&namespace(), &owner()), trailing);
}

#[test]
fn rejects_inconsistent_and_noncanonical_allocation_frontiers() {
    let dir = tempfile::tempdir().unwrap();
    let mut catalog = create(dir.path());
    for (next_sequence, next_lock_token) in [(0, 1), (1, 0), (1, 2)] {
        let counters = QueueCounters {
            next_sequence,
            next_lock_token,
        };
        assert!(
            catalog
                .insert(
                    owner(),
                    Queue {
                        counters,
                        ..queue()
                    }
                )
                .is_err()
        );
        rejects_replacement(
            keys::queue_counters(&namespace(), &owner()),
            codec::encode(&counters).unwrap(),
        );
    }
    let shadow = owner().dead_letter_queue().unwrap();
    for raw in [
        vec![1, 2, 1],
        vec![1, 1, 2],
        vec![1, 1, 0],
        vec![1, 1, 1, 0],
    ] {
        rejects_replacement(keys::queue_counters(&namespace(), &shadow), raw);
    }
}

#[test]
fn caps_pending_owners_before_any_head_is_visited() {
    let mut facts = Facts::default();
    let config = codec::queue::encode(&queue().config).unwrap();
    for n in 0..MAX_QUEUES {
        let path = EntityPath::new(format!("queue-{n}")).unwrap();
        facts
            .observe(&keys::queue_config(&namespace(), &path), &config)
            .unwrap();
    }
    assert!(matches!(
        facts.observe(&keys::queue_config(&namespace(), &owner()), &config),
        Err(Error::Limit)
    ));
    assert!(facts.finish().is_err());
}
