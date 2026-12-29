use super::*;
use domain_scalars::keys::{CLOCK, INDEX_EPOCH};
use std::path::PathBuf;

#[cfg(feature = "namespace-queue-commands-fixture")]
mod commands;

fn root() -> PathBuf {
    PathBuf::from(std::env::var_os(CHILD_ROOT).unwrap())
}

fn index() -> GroupIndexSecret {
    GroupIndexSecret::from_key_material(11, &[42; 32]).unwrap()
}

fn versions() -> BTreeMap<u64, WrappingKey> {
    let mut versions = keys();
    versions.insert(2, WrappingKey::test_key(2, &[8; 32]).unwrap());
    versions
}

fn damaged() -> impl Iterator<Item = (PathBuf, &'static [u8], bool, bool)> {
    [false, true].into_iter().flat_map(|populated| {
        [
            ("missing-clock", CLOCK, false),
            ("missing-index", INDEX_EPOCH, false),
            ("corrupt-clock", CLOCK, true),
            ("corrupt-index", INDEX_EPOCH, true),
        ]
        .into_iter()
        .map(move |(name, key, corrupt)| {
            (
                root().join(format!("{name}-{populated}")),
                key,
                corrupt,
                populated,
            )
        })
    })
}

#[test]
#[ignore = "selected by the namespace bootstrap parent"]
fn writer() {
    observation::enter("bootstrap::writer");
    let versions = versions();
    let operations = FixtureKeyOperations(&versions);
    for (dir, key, corrupt, populated) in damaged() {
        let mut store =
            NamespaceCatalog::create(&dir, namespace(), GROUP, &operations, 1, &index()).unwrap();
        if populated {
            store
                .insert(path("orders"), fresh(7), Timestamp::from_millis(500))
                .unwrap();
        }
        drop(store);
        let (_, mut frame) = image(&dir)
            .1
            .into_iter()
            .find(|(k, _)| k.as_slice() == key)
            .unwrap();
        let replacement = corrupt.then(|| {
            *frame.last_mut().unwrap() ^= 1;
            frame
        });
        edit_record(&dir, key.to_vec(), replacement);
    }
    for name in ["empty", "queues", "late"] {
        let mut store = NamespaceCatalog::create(
            &root().join(name),
            namespace(),
            GROUP,
            &operations,
            1,
            &index(),
        )
        .unwrap();
        assert_eq!(store.clock(), Timestamp::UNIX_EPOCH);
        if name != "empty" {
            for (i, generation) in [1, 7, 9].into_iter().enumerate() {
                store
                    .insert(
                        path(&format!("queue{i}")),
                        fresh(generation),
                        Timestamp::from_millis(500 + i as u64),
                    )
                    .unwrap();
            }
        }
    }
    let shadow = path("queue2").dead_letter_queue().unwrap();
    edit_record(
        &root().join("late"),
        keys::queue_config(&namespace(), &shadow),
        None,
    );
}

#[test]
#[ignore = "selected by the namespace bootstrap parent"]
fn reader() {
    observation::enter("bootstrap::reader");
    let versions = versions();
    let operations = FixtureKeyOperations(&versions);
    for (dir, _, _, _) in damaged() {
        let before = image(&dir);
        assert!(matches!(
            NamespaceCatalog::reopen(&dir, namespace(), GROUP, &operations, 1, &index()),
            Err(Error::Corrupt)
        ));
        assert_eq!(image(&dir), before);
    }
    for name in ["empty", "queues", "late"] {
        let dir = root().join(name);
        let before = image(&dir);
        let open = |secret: &GroupIndexSecret| {
            NamespaceCatalog::reopen(&dir, namespace(), GROUP, &operations, 1, secret)
        };
        if name == "late" {
            assert!(matches!(open(&index()), Err(Error::Corrupt)));
            assert_eq!(image(&dir), before);
            continue;
        }
        for wrong in [
            GroupIndexSecret::from_key_material(11, &[43; 32]).unwrap(),
            GroupIndexSecret::from_key_material(12, &[42; 32]).unwrap(),
        ] {
            assert!(matches!(open(&wrong), Err(Error::Corrupt)));
            assert_eq!(image(&dir), before);
        }
        for (namespace, id) in [
            (namespace(), [8; 32]),
            (NamespaceName::new("other").unwrap(), GROUP),
        ] {
            assert!(
                NamespaceCatalog::reopen(&dir, namespace, id, &operations, 1, &index()).is_err()
            );
            assert_eq!(image(&dir), before);
        }
        assert!(matches!(
            NamespaceCatalog::reopen(&dir, namespace(), GROUP, &operations, 2, &index()),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(image(&dir), before);
        let store = open(&index()).unwrap();
        let expected = if name == "empty" {
            assert_eq!(before.1.len(), 2);
            assert!(store.queue(&path("queue0")).is_none());
            Timestamp::UNIX_EPOCH
        } else {
            assert_eq!(before.1.len(), 11);
            for (i, generation) in [1, 7, 9].into_iter().enumerate() {
                assert_eq!(
                    store.queue(&path(&format!("queue{i}"))),
                    Some(&fresh(generation))
                );
            }
            Timestamp::from_millis(502)
        };
        assert_eq!(store.clock(), expected);
        drop(store);
        let resumed = image(&dir);
        assert_ne!(before.0, resumed.0);
        assert_eq!(before.1, resumed.1);
        let rotated =
            NamespaceCatalog::rotate(&dir, namespace(), GROUP, &operations, 1, 2, &index())
                .unwrap();
        assert_eq!(rotated.clock(), expected);
        drop(rotated);
        let after = image(&dir);
        assert_ne!(resumed.0, after.0);
        assert_eq!(before.1, after.1);
        assert!(matches!(open(&index()), Err(Error::KeyUnavailable)));
        assert!(matches!(
            NamespaceCatalog::reopen(
                &dir,
                namespace(),
                GROUP,
                &FixtureKeyOperations(&keys()),
                2,
                &index()
            ),
            Err(Error::KeyUnavailable)
        ));
        let only_new = BTreeMap::from([(2, WrappingKey::test_key(2, &[8; 32]).unwrap())]);
        assert!(matches!(
            NamespaceCatalog::reopen(
                &dir,
                namespace(),
                GROUP,
                &FixtureKeyOperations(&only_new),
                2,
                &index()
            ),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(image(&dir), after);
        let reopened =
            NamespaceCatalog::reopen(&dir, namespace(), GROUP, &operations, 2, &index()).unwrap();
        assert_eq!(reopened.clock(), expected);
    }
}

#[tokio::test]
async fn cold_bootstrap_requires_both_authorities_and_preserves_clock_across_rotation() {
    let dir = tempfile::tempdir().unwrap();
    child(dir.path(), "bootstrap::writer").await;
    let late = image(&dir.path().join("late"));
    let empty = image(&dir.path().join("empty"));
    child(dir.path(), "bootstrap::reader").await;
    assert_eq!(image(&dir.path().join("late")), late);
    let reopened = image(&dir.path().join("empty"));
    assert_ne!(empty.0, reopened.0);
    assert_eq!(empty.1, reopened.1);
}
