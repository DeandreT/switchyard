use super::*;
use crate::encryption::{
    FixtureKeyProvider, RotationTag, WrappingKey,
    namespace::{CONTROL, ENTRY, Inventory},
};
use domain_scalars::{QueueCounters, keys::queue_counters};
use std::cell::RefCell;
use tempfile::TempDir;

const ROTATE: Intent = Intent::Rotate { active: 1, next: 2 };
type Image = (
    Vec<(crate::Key, crate::Value)>,
    Vec<(crate::Key, crate::Value)>,
);
type Directories = [TempDir; 3];

fn owner() -> EntityPath {
    EntityPath::new("orders").unwrap()
}

fn queue(n: u64) -> Queue {
    Queue {
        generation: 7 + n,
        config: Default::default(),
        counters: QueueCounters {
            next_sequence: 40 + n,
            next_lock_token: 20 + n,
        },
        shadow_counters: QueueCounters {
            next_sequence: 1,
            next_lock_token: 3 + n,
        },
    }
}

fn directories() -> Directories {
    std::array::from_fn(|i| {
        let dir = tempfile::tempdir().unwrap();
        create(dir.path())
            .insert(
                owner(),
                queue(i as u64),
                Timestamp::from_millis(100 + i as u64),
            )
            .unwrap();
        dir
    })
}

fn images(dirs: &Directories) -> [Image; 3] {
    dirs.each_ref().map(|dir| image(dir.path()))
}

fn exclusive(dirs: &Directories) {
    for dir in dirs {
        assert!(matches!(
            FjallStore::recover_envelope_fixture(dir.path(), PROFILE),
            Err(Error::Storage(_))
        ));
    }
}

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

fn validate_all<'a>(
    dirs: &Directories,
    ops: &'a [FixtureKeyOperations<'_, Provider>; 3],
    intents: [Intent; 3],
) -> Result<Vec<Validated<'a, NamespaceFacts>>, Error> {
    dirs.iter()
        .zip(ops)
        .zip(intents)
        .map(|((dir, ops), intent)| {
            NamespaceCatalog::validate(dir.path(), ns(), GROUP, ops, intent, &index())
        })
        .collect()
}

fn stage_all(
    validated: Vec<Validated<'_, NamespaceFacts>>,
) -> Result<Vec<Staged<NamespaceFacts>>, Error> {
    validated.into_iter().map(Validated::stage).collect()
}

#[test]
fn drop_releases_all_directories_without_publishing() {
    let dirs = directories();
    let before = images(&dirs);
    for stage in [false, true] {
        let providers = providers();
        let ops = providers.each_ref().map(FixtureKeyOperations);
        let validated = validate_all(&dirs, &ops, [ROTATE; 3]).unwrap();
        exclusive(&dirs);
        for provider in &providers {
            assert_eq!(*provider.requests.borrow(), [1, 1]);
        }
        if stage {
            let staged = stage_all(validated).unwrap();
            exclusive(&dirs);
            for provider in &providers {
                assert_eq!(*provider.requests.borrow(), [1, 1, 2, 2]);
            }
            drop(staged);
        } else {
            drop(validated);
        }
        assert_eq!(images(&dirs), before);
    }
}

#[test]
fn final_missing_historical_key_or_invalid_queue_prevents_all_preparation() {
    for missing in [true, false] {
        let dirs = directories();
        let path = dirs[2].path();
        let mut providers = providers();
        let mut last = NamespaceCatalog::rotate(
            path,
            ns(),
            GROUP,
            &FixtureKeyOperations(&keys()),
            1,
            2,
            &index(),
        )
        .unwrap();
        if missing {
            providers[2].keys.remove(&1);
        } else {
            // Authenticated, canonical, but impossible shadow frontier.
            let shadow = owner().dead_letter_queue().unwrap();
            let raw = codec::encode(&queue(2).counters).unwrap();
            last.catalog
                .store
                .apply(
                    WriteBatch::default().put(queue_counters(&ns(), &shadow), raw),
                    resolve,
                )
                .unwrap();
        }
        drop(last);
        let before = images(&dirs);
        let ops = providers.each_ref().map(FixtureKeyOperations);
        let result = validate_all(&dirs, &ops, [ROTATE, ROTATE, Intent::Resume(2)]);
        if missing {
            assert!(matches!(result, Err(Error::KeyUnavailable)));
            assert_eq!(*providers[2].requests.borrow(), [2, 1]);
        } else {
            assert!(matches!(result, Err(Error::Corrupt)));
            assert_eq!(*providers[2].requests.borrow(), [2, 1, 2]);
        }
        for provider in &providers[..2] {
            assert_eq!(*provider.requests.borrow(), [1, 1]);
        }
        drop(result);
        assert_eq!(images(&dirs), before);
    }
}

#[test]
fn last_wrap_or_signature_refusal_discards_every_staged_writer() {
    let dirs = directories();
    let before = images(&dirs);
    for refusal in [3, 4] {
        let mut providers = providers();
        providers[2].refuse = Some(refusal);
        let ops = providers.each_ref().map(FixtureKeyOperations);
        let validated = validate_all(&dirs, &ops, [ROTATE; 3]).unwrap();
        assert!(matches!(stage_all(validated), Err(Error::KeyUnavailable)));
        for provider in &providers[..2] {
            assert_eq!(*provider.requests.borrow(), [1, 1, 2, 2]);
        }
        assert_eq!(*providers[2].requests.borrow(), [1, 1, 2, 2][..refusal]);
        assert_eq!(images(&dirs), before);
    }
}

fn appended(before: &Image, after: &Image, version: u64) {
    let (meta, records) = after;
    assert_eq!(records, &before.1);
    assert_eq!(meta.len(), 2);
    assert_eq!(meta[0], before.0[0]);
    assert_eq!(meta[1].0, CONTROL);
    let prior = &before.0[1].1;
    let control = &meta[1].1;
    assert_eq!(control.len(), prior.len() + ENTRY);
    assert!(control.starts_with(&prior[..prior.len() - size_of::<RotationTag>()]));
    Inventory::recover(
        &group(&ns(), GROUP).unwrap().0,
        &FixtureKeyOperations(&keys()),
        control,
        Intent::Resume(version),
    )
    .unwrap();
}

fn check(catalog: &NamespaceCatalog, n: u64, version: u64) {
    assert_eq!(catalog.clock(), Timestamp::from_millis(100 + n));
    assert_eq!(catalog.queue(&owner()), Some(&queue(n)));
    let reader = &catalog.catalog.store.reader;
    assert_eq!(reader.writer.as_ref().unwrap().reference.version, version);
    index()
        .verify(
            &reader.scope,
            &reader.catalog(INDEX_EPOCH).unwrap().unwrap(),
        )
        .unwrap();
}

#[test]
fn public_rotation_and_reopen_each_append_one_epoch() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path())
        .insert(owner(), queue(0), Timestamp::from_millis(100))
        .unwrap();
    let before = image(dir.path());
    let ops = FixtureKeyOperations(&keys());
    let rotate = |active, next| {
        NamespaceCatalog::rotate(dir.path(), ns(), GROUP, &ops, active, next, &index())
    };
    check(&rotate(1, 2).unwrap(), 0, 2);
    let rotated = image(dir.path());
    appended(&before, &rotated, 2);
    for (active, next) in [(1, 2), (2, 2), (2, 1)] {
        assert!(matches!(rotate(active, next), Err(Error::KeyUnavailable)));
    }
    assert_eq!(image(dir.path()), rotated);
    let catalog = NamespaceCatalog::reopen(dir.path(), ns(), GROUP, &ops, 2, &index()).unwrap();
    check(&catalog, 0, 2);
    drop(catalog);
    appended(&rotated, &image(dir.path()), 2);
}

#[test]
fn interrupted_publication_resumes_each_actual_version() {
    let dirs = directories();
    let before = images(&dirs);
    let providers = providers();
    let ops = providers.each_ref().map(FixtureKeyOperations);
    let validated = validate_all(&dirs, &ops, [ROTATE; 3]).unwrap();
    let mut staged = stage_all(validated).unwrap().into_iter();
    let first = staged.next().unwrap().publish_catalog().unwrap();
    exclusive(&dirs);
    check(&first, 0, 2);
    drop(first);
    drop(staged);
    let mixed = images(&dirs);
    appended(&before[0], &mixed[0], 2);
    assert_eq!(mixed[1..], before[1..]);

    for stale in [1, 2] {
        assert!(matches!(
            validate_all(&dirs, &ops, [Intent::Resume(stale); 3]),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(images(&dirs), mixed);
    }
    let versions = [2, 1, 1];
    let validated = validate_all(&dirs, &ops, versions.map(Intent::Resume)).unwrap();
    let staged = stage_all(validated).unwrap();
    let catalogs: Vec<_> = staged
        .into_iter()
        .map(|s| s.publish_catalog().unwrap())
        .collect();
    exclusive(&dirs);
    for (i, catalog) in catalogs.iter().enumerate() {
        check(catalog, i as u64, versions[i]);
    }
    drop(catalogs);
    let resumed = images(&dirs);
    for i in 0..3 {
        appended(&mixed[i], &resumed[i], versions[i]);
    }
}
