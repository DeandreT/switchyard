mod recovery;
#[cfg(feature = "namespace-voter-catalog-fixture")]
mod stopped;
mod voters;

use super::*;
use crate::{
    FjallStore,
    durable::FORMAT_VERSION_KEY,
    encryption::{
        FixtureKeyOperations, FixtureKeyProvider, ProtectedNative, WrappingKey,
        namespace::tests::{image, keys},
    },
};
use std::cell::RefCell;

const GROUP: [u8; 32] = [9; 32];
const ROTATE: Intent = Intent::Rotate { active: 1, next: 2 };

// The fixture adapter requests one exact key per operation: verify and
// unwrap during validation, then wrap and sign during staging.
struct Provider {
    keys: BTreeMap<u64, WrappingKey>,
    requests: RefCell<Vec<u64>>,
    refuse: Option<usize>,
}

impl FixtureKeyProvider for Provider {
    fn key(&self, version: u64) -> Option<&WrappingKey> {
        let mut requests = self.requests.borrow_mut();
        requests.push(version);
        if self.refuse == Some(requests.len()) {
            return None;
        }
        self.keys.get(&version)
    }
}

fn providers() -> [Provider; 3] {
    std::array::from_fn(|_| Provider {
        keys: keys(),
        requests: RefCell::default(),
        refuse: None,
    })
}

fn ns() -> NamespaceName {
    NamespaceName::new("warehouse").unwrap()
}

fn index() -> GroupIndexSecret {
    GroupIndexSecret::from_key_material(11, &[42; 32]).unwrap()
}

fn create(path: &Path) -> NamespaceCatalog {
    NamespaceCatalog::create(
        path,
        ns(),
        GROUP,
        &FixtureKeyOperations(&keys()),
        1,
        &index(),
    )
    .unwrap()
}

fn reopen(path: &Path) -> Result<NamespaceCatalog, Error> {
    NamespaceCatalog::reopen(
        path,
        ns(),
        GROUP,
        &FixtureKeyOperations(&keys()),
        1,
        &index(),
    )
}

#[test]
fn exact_singleton_bytes_and_group_binding() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = create(dir.path());
    let reader = &catalog.catalog.store.reader;
    let secret = index();
    let mut expected =
        b"switchyard/fixture/index/v1\0\0\0\0\0\0\0\0\x0b\x04\0\0\0\x09warehouse\0\0\0\0\0\0\0\x20"
            .to_vec();
    expected.extend_from_slice(&GROUP);
    assert_eq!(secret.input(&reader.scope), expected);
    assert!(GroupIndexSecret::from_key_material(0, &[42; 32]).is_err());
    let confirmation = reader.catalog(INDEX_EPOCH).unwrap().unwrap();
    assert_eq!(confirmation.len(), 40);
    assert_eq!(&confirmation[..8], &11_u64.to_be_bytes());
    hmac::verify(
        &hmac::Key::new(hmac::HMAC_SHA256, &[42; 32]),
        &expected,
        &confirmation[8..],
    )
    .unwrap();
    for (namespace, id) in [
        (ns(), [8; 32]),
        (NamespaceName::new("other").unwrap(), GROUP),
    ] {
        assert!(
            secret
                .verify(&group(&namespace, id).unwrap().0, &confirmation)
                .is_err()
        );
    }
    let frame = reader.native.namespace_catalog(CLOCK).unwrap().unwrap();
    assert_eq!(reader.open(CLOCK, &frame, Binding::Clock).unwrap(), [1, 0]);
    assert!(reader.catalog(CLOCK).is_err());
    drop(catalog);
    let (meta, records) = image(dir.path());
    assert_eq!(meta.len(), 2);
    assert_eq!(meta[0].1, PROFILE.to_be_bytes());
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].0, CLOCK);
    assert_eq!(records[1].0, INDEX_EPOCH);
    assert!(!records[1].1.windows(40).any(|w| w == confirmation));
    assert_eq!(&records[0].1[1..41], &records[1].1[1..41]);
    assert_ne!(&records[0].1[41..53], &records[1].1[41..53]);
}

#[test]
fn authenticated_foreign_confirmation_and_transplanted_clock_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut catalog = create(path);
    let foreign = index().confirmation(&group(&ns(), [8; 32]).unwrap().0);
    catalog
        .catalog
        .store
        .apply(WriteBatch::default().put(INDEX_EPOCH, foreign), |_, _| {
            Ok(Binding::Catalog)
        })
        .unwrap();
    drop(catalog);
    let before = image(path);
    assert!(matches!(reopen(path), Err(Error::Corrupt)));
    assert_eq!(image(path), before);

    let other = tempfile::tempdir().unwrap();
    let catalog = create(other.path());
    catalog
        .catalog
        .store
        .reader
        .native
        .publish_fixture(
            WriteBatch::default(),
            WriteBatch::default().put(CLOCK, before.1[0].1.clone()),
        )
        .unwrap();
    drop(catalog);
    let before = image(other.path());
    assert!(matches!(reopen(other.path()), Err(Error::Corrupt)));
    assert_eq!(image(other.path()), before);
}

#[test]
fn malformed_or_missing_authenticated_singletons_fail_before_writer_preparation() {
    for (key, value) in [
        (CLOCK, None),
        (INDEX_EPOCH, None),
        (CLOCK, Some(vec![1, 0, 0])),
        (CLOCK, Some(vec![2, 0])),
        (CLOCK, Some(vec![1, 128, 0])),
        (INDEX_EPOCH, Some(vec![0; 40])),
        (INDEX_EPOCH, Some(vec![0; 41])),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut store = create(path);
        let batch = match value {
            None => WriteBatch::default().delete(key),
            Some(value) => WriteBatch::default().put(key, value),
        };
        store
            .catalog
            .store
            .apply(batch, |_, key| {
                Ok(if key == CLOCK {
                    Binding::Clock
                } else {
                    Binding::Catalog
                })
            })
            .unwrap();
        drop(store);
        let before = image(path);
        // Version 3 is deliberately unavailable. Preparing it before the
        // mandatory singleton checks would mask the integrity failure.
        assert!(matches!(
            NamespaceCatalog::rotate(
                path,
                ns(),
                GROUP,
                &FixtureKeyOperations(&keys()),
                1,
                3,
                &index()
            ),
            Err(Error::Corrupt)
        ));
        assert_eq!(image(path), before);
    }
}

#[test]
fn scalar_only_relabel_interruption_and_mixed_frames_are_not_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let ops = FixtureKeyOperations(&keys());
    let scalar = dir.path().join("scalar");
    drop(QueueCatalog::create(&scalar, ns(), GROUP, &ops, 1).unwrap());
    let before = image(&scalar);
    assert!(reopen(&scalar).is_err());
    assert_eq!(image(&scalar), before);
    let scalar_group = Group::new(ns().as_str().into(), GROUP).unwrap();
    let native = ProtectedNative::recover(&scalar, &scalar_group.0).unwrap();
    native
        .publish_fixture(
            WriteBatch::default().put(FORMAT_VERSION_KEY, PROFILE.to_be_bytes()),
            WriteBatch::default(),
        )
        .unwrap();
    drop(native);
    let partial = dir.path().join("partial");
    let bootstrap = group(&ns(), GROUP).unwrap();
    drop(ProtectedNative::create(&partial, &bootstrap.0).unwrap());
    let mixed = dir.path().join("mixed");
    drop(create(&mixed));
    let pristine = image(&mixed);
    assert!(QueueCatalog::reopen(&mixed, ns(), GROUP, &ops, 1).is_err());
    assert!(FjallStore::open(&mixed).is_err());
    assert_eq!(image(&mixed), pristine);
    let native = ProtectedNative::recover(&mixed, &bootstrap.0).unwrap();
    native
        .publish_fixture(
            WriteBatch::default(),
            WriteBatch::default().put(CLOCK, vec![1, 0]),
        )
        .unwrap();
    drop(native);
    for path in [&scalar, &partial, &mixed] {
        let before = image(path);
        assert!(reopen(path).is_err());
        assert!(matches!(
            NamespaceCatalog::create(path, ns(), GROUP, &ops, 1, &index()),
            Err(Error::NotFresh)
        ));
        assert_eq!(image(path), before);
    }
}

#[test]
fn rejected_scalar_seed_never_advances_clock() {
    let dir = tempfile::tempdir().unwrap();
    let owner = EntityPath::new("orders").unwrap();
    let queue = Queue {
        generation: 7,
        config: Default::default(),
        counters: Default::default(),
        shadow_counters: Default::default(),
    };
    let mut catalog = create(dir.path());
    let time = Timestamp::from_millis(300);
    catalog.insert(owner.clone(), queue, time).unwrap();
    drop(catalog);
    let mut reopened = reopen(dir.path()).unwrap();
    let prior = reopened
        .catalog
        .store
        .reader
        .native
        .namespace_catalog(CLOCK)
        .unwrap()
        .unwrap();
    assert!(
        reopened
            .insert(owner, queue, Timestamp::from_millis(400))
            .is_err()
    );
    assert!(
        reopened
            .insert(
                EntityPath::new("other").unwrap(),
                queue,
                Timestamp::from_millis(299)
            )
            .is_err()
    );
    assert_eq!(reopened.clock(), time);
    assert_eq!(
        reopened
            .catalog
            .store
            .reader
            .native
            .namespace_catalog(CLOCK)
            .unwrap()
            .unwrap(),
        prior
    );
    drop(reopened);
    assert_eq!(reopen(dir.path()).unwrap().clock(), time);
}

#[cfg(feature = "namespace-queue-commands-fixture")]
#[test]
fn replacement_checks_live_generation_and_preserves_all_other_frames() {
    use crate::encryption::namespace::{BATCH, CONTROL};
    use domain_scalars::{QueueConfig, QueueCounters, keys};

    let dir = tempfile::tempdir().unwrap();
    let mut catalog = create(dir.path());
    let owner = EntityPath::new("orders").unwrap();
    let shadow = owner.dead_letter_queue().unwrap();
    let spare = EntityPath::new("spare").unwrap();
    let queue = Queue {
        generation: 8,
        config: QueueConfig::default(),
        counters: QueueCounters {
            next_sequence: 23,
            next_lock_token: 12,
        },
        shadow_counters: QueueCounters {
            next_sequence: 1,
            next_lock_token: 5,
        },
    };
    let time = Timestamp::from_millis(20);
    let later = Timestamp::from_millis(30);
    catalog.insert(owner.clone(), queue, time).unwrap();
    catalog.insert(spare.clone(), queue, time).unwrap();
    let retained = |catalog: &NamespaceCatalog| {
        let native = &catalog.catalog.store.reader.native;
        let rows = native.scan_from(b"", b"", BATCH + 1).unwrap();
        assert!(rows.len() <= BATCH);
        (native.namespace_control(CONTROL).unwrap(), rows)
    };
    let before = retained(&catalog);
    let parent = QueueConfig {
        max_delivery_count: 17,
        ..queue.config
    };
    catalog
        .replace_config(&owner, 8, queue.config, later)
        .unwrap();
    for (target, generation, clock) in [
        (&owner, 7, later),
        (&owner, 9, later),
        (&owner, 8, Timestamp::from_millis(19)),
        (&shadow, 8, later),
        (&EntityPath::new("missing").unwrap(), 8, later),
    ] {
        assert!(matches!(
            catalog.replace_config(target, generation, parent, clock),
            Err(Error::Address)
        ));
    }
    let invalid = QueueConfig {
        requires_session: true,
        ..parent
    };
    assert!(matches!(
        catalog.replace_config(&owner, 8, invalid, later),
        Err(Error::Corrupt)
    ));
    assert_eq!(catalog.clock(), time);
    assert_eq!(catalog.queue(&owner), Some(&queue));
    assert!(retained(&catalog) == before);

    let changed = |old: &[(crate::Key, crate::Value)], new: &[(crate::Key, crate::Value)]| {
        assert_eq!(old.len(), new.len());
        old.iter()
            .zip(new)
            .filter_map(|((key, value), (next_key, next_value))| {
                assert_eq!(key, next_key);
                (value != next_value).then(|| key.clone())
            })
            .collect::<Vec<_>>()
    };
    catalog.replace_config(&owner, 8, parent, time).unwrap();
    let after = retained(&catalog);
    assert!(before.0 == after.0);
    assert_eq!(
        changed(&before.1, &after.1),
        [CLOCK.to_vec(), keys::queue_config(&ns(), &owner)]
    );
    let pair = QueueConfig {
        lock_duration_millis: 4500,
        ..parent
    };
    catalog.replace_config(&owner, 8, pair, later).unwrap();
    let paired = retained(&catalog);
    assert!(after.0 == paired.0);
    assert_eq!(
        changed(&after.1, &paired.1),
        [
            CLOCK.to_vec(),
            keys::queue_config(&ns(), &owner),
            keys::queue_config(&ns(), &shadow),
        ]
    );
    // Reopen so the head is readable from the historical inventory even
    // without a writer. A sealing failure must not change cached facts.
    drop(catalog);
    let mut catalog = reopen(dir.path()).unwrap();
    let resumed = retained(&catalog);
    catalog.catalog.store.reader.writer = None;
    assert!(matches!(
        catalog.replace_config(&owner, 8, parent, Timestamp::from_millis(40)),
        Err(Error::Retired)
    ));
    // A retired handle must also refuse an otherwise successful no-op.
    catalog.catalog.store.retired = true;
    assert!(matches!(catalog.writable_namespace(), Err(Error::Retired)));
    assert!(matches!(
        catalog.replace_config(&owner, 8, pair, later),
        Err(Error::Retired)
    ));
    assert!(retained(&catalog) == resumed);
    let expected = Queue {
        config: pair,
        ..queue
    };
    assert_eq!(catalog.queue(&owner), Some(&expected));
    assert_eq!(catalog.clock(), later);
    drop(catalog);
    let reopened = reopen(dir.path()).unwrap();
    assert_eq!(reopened.clock(), later);
    assert_eq!(reopened.queue(&owner), Some(&expected));
    assert_eq!(reopened.queue(&spare), Some(&queue));
}
