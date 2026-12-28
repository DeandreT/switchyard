use super::*;
use crate::durable::FORMAT_VERSION_KEY;

#[test]
fn recovery_never_creates_or_repairs_missing_keyspaces_or_markers() {
    let parent = tempfile::tempdir().unwrap();
    let missing = parent.path().join("missing");
    let key = WrappingKey::generate(1).unwrap();
    let recover =
        |path: &Path| FixtureStore::recover_fjall(path, scope(), Some(&key), |_| Ok(Record::Clock));
    for path in [missing.as_path(), parent.path()] {
        assert!(matches!(
            recover(path),
            Err(Error::Storage(StorageError::Backend {
                operation: "recover an existing store directory",
                ..
            }))
        ));
    }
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
        (
            vec!["meta", "records"],
            Some(INDEXED_PROFILE.to_be_bytes().to_vec()),
        ),
        (vec!["meta", "records", "other"], Some(vec![1, 2, 3])),
        (vec!["meta"], Some(INDEXED_PROFILE.to_be_bytes().to_vec())),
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
        assert_eq!(image(path), before);
        // Even a malformed or wrong marker must lose to an inventory error.
        // With both spaces present it must win over the invalid retained rows.
        for error in [
            ProtectedNative::recover(path, &scope()).err().unwrap(),
            recover(path).err().unwrap(),
        ] {
            match (names == ["meta", "records"], &marker) {
                (false, _) => assert!(
                    matches!(error, Error::Storage(StorageError::CorruptMetadata { detail })
                    if detail == "snapshot provenance requires exactly the meta and records keyspaces")
                ),
                (true, None) => assert!(matches!(error, Error::Corrupt)),
                (true, Some(bytes)) if bytes.len() == 3 => assert!(matches!(error,
                    Error::Storage(StorageError::CorruptMetadata { detail })
                        if detail == "format version record is 3 bytes, expected 4")),
                (true, Some(_)) => assert!(matches!(
                    error,
                    Error::Storage(StorageError::UnsupportedStoreFormat {
                        found: INDEXED_PROFILE,
                        expected: PROFILE
                    })
                )),
            }
        }
        assert_eq!(image(path), before);
    }
}

#[test]
fn recovery_accepts_inventory_and_counts_the_marker_in_the_native_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let native = ProtectedNative::create(path, &scope()).unwrap();
    let mut metadata = WriteBatch::default();
    for n in 0..MAX_EPOCHS + 4 {
        metadata.push_put(format!("key/{n:03}").into_bytes(), n.to_be_bytes());
    }
    native
        .publish_fixture(metadata, WriteBatch::default())
        .unwrap();
    drop(native);

    let before = image(path);
    assert_eq!(before["meta"][0].0, FORMAT_VERSION_KEY);
    let recovered = ProtectedNative::recover(path, &scope()).unwrap();
    assert_eq!(
        recovered.fixture_inventory().unwrap(),
        before["meta"][1..MAX_EPOCHS + 3]
    );
    drop(recovered);
    assert_eq!(image(path), before);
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
                Err(Error::Storage(StorageError::Backend {
                    operation: "recover an existing store directory",
                    ..
                }))
            ));
            assert!(matches!(
                FjallStore::open(path),
                Err(StorageError::Backend {
                    operation: "open the store directory",
                    ..
                })
            ));
            assert_eq!(
                store.read(Record::Clock, b"a").unwrap(),
                Some(b"last".to_vec())
            );
            assert!(store.read(Record::Clock, b"aa").unwrap().is_none());
            for (start, limit) in [
                (b"".as_slice(), 0),
                (b"", 1),
                (b"a", 4),
                (b"a\0", 4),
                (b"z", 4),
            ] {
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
        assert_eq!(image(path), before);
        assert!(
            matches!(FjallStore::open(path), Err(StorageError::UnsupportedStoreFormat { found, .. }) if found == profile)
        );
        assert_eq!(image(path), before);
        let reopened = recover().unwrap();
        check(&reopened);
        drop(reopened);
        assert_eq!(image(path), before);
    }
}
