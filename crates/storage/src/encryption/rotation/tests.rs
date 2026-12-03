use super::*;

fn scope() -> Scope {
    Scope::new("fixture".into(), [9; 32]).unwrap()
}

fn resolve(_: &[u8]) -> Result<Record<'static>, Error> {
    Ok(Record::Clock)
}

fn rows(store: &FixtureStore) -> Vec<(Key, Value)> {
    store.backend.scan(b"", b"", MAX_ROWS).unwrap()
}

fn versions(store: &FixtureStore) -> Vec<u64> {
    rows(store)
        .iter()
        .map(|(_, frame)| frame_reference(frame).unwrap().version)
        .collect()
}

fn rewrite(store: &mut FixtureStore) {
    let mut next = Some(Vec::new());
    while let Some(cursor) = next {
        next = store.rewrite_page(&cursor, resolve).unwrap().next;
    }
}

#[test]
fn interrupted_rotation_restore_and_retirement_preserve_order_and_key_epochs() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let target = root.path().join("target");
    let mut keys = BTreeMap::from([
        (1, WrappingKey::generate(1).unwrap()),
        (2, WrappingKey::generate(2).unwrap()),
    ]);
    let mut store = FixtureStore::create_rotating_fjall(&source, scope(), &keys, 1).unwrap();
    let mut writes = WriteBatch::default();
    for n in 1..=9 {
        writes.push_put(vec![n], vec![n; 32]);
    }
    store.apply(writes, resolve).unwrap();
    let original = rows(&store);
    store.rotate_to(&keys, 2).unwrap();
    assert_eq!(store.active_wrapping_version().unwrap(), 2);
    assert!(matches!(
        store.retire_fixture_version(1),
        Err(Error::VersionInUse)
    ));
    store.write_fault = 1;
    assert!(matches!(
        store.rewrite_page(b"", resolve),
        Err(Error::Retired)
    ));
    drop(store);

    let mut store = FixtureStore::recover_rotating_fjall(&source, scope(), &keys, resolve).unwrap();
    assert_eq!(store.active_wrapping_version().unwrap(), 2);
    assert_eq!(rows(&store), original);
    store.activate_rotation(&keys).unwrap();
    store.write_fault = 2;
    assert!(matches!(
        store.rewrite_page(b"", resolve),
        Err(Error::Retired)
    ));
    drop(store);

    let mut store = FixtureStore::recover_rotating_fjall(&source, scope(), &keys, resolve).unwrap();
    let mixed = rows(&store);
    assert_eq!(versions(&store), [2, 2, 2, 2, 1, 1, 1, 1, 1]);
    let image = store.capture_protected_image().unwrap();
    drop(store);

    let mut store = FixtureStore::recover_rotating_fjall(&source, scope(), &keys, resolve).unwrap();
    assert_eq!(rows(&store), mixed);
    store.activate_rotation(&keys).unwrap();
    assert_eq!(store.rewrite_page(b"", resolve).unwrap().rewritten, 0);
    assert_eq!(rows(&store), mixed);
    rewrite(&mut store);
    assert_eq!(versions(&store), [2; 9]);
    assert!(matches!(
        store.retire_fixture_version(1),
        Err(Error::VersionInUse)
    ));

    for absent in [1, 2] {
        let key = keys.remove(&absent).unwrap();
        assert!(matches!(
            FixtureStore::restore_rotating_fjall(&target, scope(), &keys, &image, resolve, |_| Ok(
                ()
            ),),
            Err(Error::KeyUnavailable)
        ));
        assert!(!target.exists());
        keys.insert(absent, key);
    }
    assert!(matches!(
        FixtureStore::restore_rotating_fjall(
            &target,
            Scope::new("wrong".into(), [9; 32]).unwrap(),
            &keys,
            &image,
            resolve,
            |_| Ok(()),
        ),
        Err(Error::Corrupt)
    ));
    assert!(!target.exists());
    assert!(matches!(
        FixtureStore::restore_rotating_fjall(&target, scope(), &keys, &image, resolve, |_| Err(
            Error::Address
        ),),
        Err(Error::Address)
    ));
    assert!(!target.exists());
    let mut restored =
        FixtureStore::restore_rotating_fjall(&target, scope(), &keys, &image, resolve, |_| Ok(()))
            .unwrap();
    assert_eq!(rows(&restored), mixed);
    assert!(matches!(
        restored.apply(WriteBatch::default(), resolve),
        Err(Error::KeyUnavailable)
    ));
    assert!(matches!(
        restored.retire_fixture_version(1),
        Err(Error::VersionInUse)
    ));
    let (error, image) = *restored.release_protected_image(image).unwrap_err();
    assert!(matches!(error, Error::Address));
    restored.activate_rotation(&keys).unwrap();
    restored
        .apply(WriteBatch::default().put(vec![1], vec![1; 32]), resolve)
        .unwrap();
    let replacement = restored.ciphertext(&[1]).unwrap().unwrap();
    assert_ne!(
        frame_reference(&replacement).unwrap(),
        frame_reference(&mixed[0].1).unwrap()
    );
    assert_eq!(&replacement[41..53], &[0; 12]);
    assert_eq!(&mixed[0].1[41..53], &[0; 12]);
    assert_ne!(&replacement[57..89], &mixed[0].1[57..89]);
    rewrite(&mut restored);
    restored.retire_fixture_version(1).unwrap();
    store.release_protected_image(image).unwrap();
    store.retire_fixture_version(1).unwrap();
    drop((restored, store));
    keys.remove(&1);
    for path in [source, target] {
        let reopened =
            FixtureStore::recover_rotating_fjall(&path, scope(), &keys, resolve).unwrap();
        let actual = reopened.scan(b"", b"", 10, resolve).unwrap();
        assert_eq!(
            actual,
            (1..=9).map(|n| (vec![n], vec![n; 32])).collect::<Vec<_>>()
        );
    }
}

#[test]
fn changed_or_incomplete_pretrusted_image_never_publishes() {
    let root = tempfile::tempdir().unwrap();
    let original = root.path().join("original");
    let target = root.path().join("target");
    let keys = BTreeMap::from([(1, WrappingKey::generate(1).unwrap())]);
    let mut store = FixtureStore::create_rotating_fjall(&original, scope(), &keys, 1).unwrap();
    store
        .apply(
            WriteBatch::default()
                .put(vec![1], vec![1; 32])
                .put(vec![2], vec![2; 32]),
            resolve,
        )
        .unwrap();
    let mut image = store.capture_protected_image().unwrap();
    for tamper in [true, false] {
        if tamper {
            *image.records[0].1.last_mut().unwrap() ^= 1;
        } else {
            *image.records[0].1.last_mut().unwrap() ^= 1;
            image.records.pop();
        }
        assert!(matches!(
            FixtureStore::restore_rotating_fjall(&target, scope(), &keys, &image, resolve, |_| Ok(
                ()
            ),),
            Err(Error::Corrupt)
        ));
        assert!(!target.exists());
    }
}
