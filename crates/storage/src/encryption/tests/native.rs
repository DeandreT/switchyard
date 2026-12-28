use super::*;
use crate::durable::{FORMAT_VERSION_KEY, read_entry};
use fjall::{Database, KeyspaceCreateOptions, PersistMode};

// Enumerate what actually exists before looking up any keyspace. A probe
// must not repair a missing keyspace or ignore an unexpected one.
fn image(path: &Path) -> BTreeMap<String, Vec<(Key, Value)>> {
    let db = Database::recover(Database::builder(path).into_config()).unwrap();
    db.list_keyspace_names()
        .into_iter()
        .map(|name| {
            let name = std::str::from_utf8(name.as_bytes()).unwrap().to_owned();
            let space = db.keyspace(&name, KeyspaceCreateOptions::default).unwrap();
            let rows = space.iter().map(|row| read_entry(row).unwrap()).collect();
            (name, rows)
        })
        .collect()
}

#[test]
fn recovery_never_creates_or_repairs_missing_keyspaces_or_markers() {
    let parent = tempfile::tempdir().unwrap();
    let missing = parent.path().join("missing");
    let key = WrappingKey::generate(1).unwrap();
    let recover =
        |path: &Path| FixtureStore::recover_fjall(path, scope(), Some(&key), |_| Ok(Record::Clock));
    assert!(recover(&missing).is_err());
    assert!(recover(parent.path()).is_err());
    assert_eq!(parent.path().read_dir().unwrap().count(), 0);

    for (names, marker) in [
        (vec!["meta"], Some(PROFILE.to_be_bytes().to_vec())),
        (vec!["records"], None),
        (vec!["meta", "other"], Some(PROFILE.to_be_bytes().to_vec())),
        (
            vec!["meta", "records", "other"],
            Some(PROFILE.to_be_bytes().to_vec()),
        ),
        (vec!["meta", "records"], None),
        (vec!["meta", "records"], Some(vec![1, 2, 3])),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = Database::builder(path).open().unwrap();
        for &name in &names {
            let space = db.keyspace(name, KeyspaceCreateOptions::default).unwrap();
            space
                .insert(b"retained".as_slice(), name.as_bytes())
                .unwrap();
            if name == "meta"
                && let Some(bytes) = &marker
            {
                space.insert(FORMAT_VERSION_KEY, bytes.as_slice()).unwrap();
            }
        }
        db.persist(PersistMode::SyncAll).unwrap();
        drop(db);
        let before = image(path);
        assert!(matches!(
            FixtureStore::create_fjall(path, scope(), &key),
            Err(Error::NotFresh)
        ));
        let result = recover(path);
        if names == ["meta", "records"] && marker.is_none() {
            assert!(matches!(result, Err(Error::Corrupt)));
        } else {
            assert!(matches!(
                result,
                Err(Error::Storage(StorageError::CorruptMetadata { .. }))
            ));
        }
        assert_eq!(image(path), before);
    }
}

#[test]
fn legacy_profiles_match_memory_and_release_exclusive_ownership_on_drop() {
    let key = WrappingKey::generate(1).unwrap();
    let profiles: [(fn() -> Scope, u32); 3] = [
        (scope, PROFILE),
        (|| scope().with_protected_indexes(), INDEXED_PROFILE),
        (|| scope().with_protected_application(), APPLICATION_PROFILE),
    ];
    for (make_scope, profile) in profiles {
        let parent = tempfile::tempdir().unwrap();
        let path = &parent.path().join("fresh");
        let recover =
            || FixtureStore::recover_fjall(path, make_scope(), Some(&key), |_| Ok(Record::Clock));
        let mut memory = FixtureStore::memory(make_scope(), &key).unwrap();
        let mut disk = FixtureStore::create_fjall(path, make_scope(), &key).unwrap();
        let batch = WriteBatch::default()
            .put(b"z", b"outside")
            .put(b"aa", b"first")
            .put(b"a", b"replace")
            .delete(b"aa")
            .put(b"a", b"last")
            .put(b"a\0", b"next");
        for store in [&mut memory, &mut disk] {
            store.apply(batch.clone(), |_| Ok(Record::Clock)).unwrap();
        }
        let check = |store: &FixtureStore| {
            assert!(matches!(
                recover(),
                Err(Error::Storage(StorageError::Backend { .. }))
            ));
            assert!(matches!(
                FjallStore::open(path),
                Err(StorageError::Backend { .. })
            ));
            assert_eq!(
                store.read(Record::Clock, b"a").unwrap(),
                Some(b"last".to_vec())
            );
            assert!(store.read(Record::Clock, b"aa").unwrap().is_none());
            for (start, limit) in [(b"".as_slice(), 0), (b"", 1), (b"a\0", 4), (b"z", 4)] {
                let scan =
                    |s: &FixtureStore| s.scan(b"a", start, limit, |_| Ok(Record::Clock)).unwrap();
                assert_eq!(scan(store), scan(&memory));
                assert_eq!(
                    store.scan_keys(b"a", limit).unwrap(),
                    memory.scan_keys(b"a", limit).unwrap()
                );
            }
        };
        check(&disk);
        drop(disk);
        let before = image(path);
        assert_eq!(
            before["meta"][0],
            (FORMAT_VERSION_KEY.to_vec(), profile.to_be_bytes().to_vec())
        );
        assert_eq!(before["meta"].len(), 2);
        let wrong = if profile == PROFILE {
            scope().with_protected_indexes()
        } else {
            scope()
        };
        assert!(matches!(
            FixtureStore::recover_fjall(path, wrong, Some(&key), |_| Ok(Record::Clock)),
            Err(Error::Storage(StorageError::UnsupportedStoreFormat { found, .. })) if found == profile
        ));
        assert!(
            matches!(FjallStore::open(path), Err(StorageError::UnsupportedStoreFormat { found, .. }) if found == profile)
        );
        let reopened = recover().unwrap();
        check(&reopened);
        drop(reopened);
        assert_eq!(image(path), before);
    }
}
