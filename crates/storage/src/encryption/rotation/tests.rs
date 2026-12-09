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
    let image = store.capture_protected_image(&keys).unwrap();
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
    let (error, image) = *restored.release_protected_image(&keys, image).unwrap_err();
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
    store.release_protected_image(&keys, image).unwrap();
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
    let mut image = store.capture_protected_image(&keys).unwrap();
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

// The pre-operations recipe, independent of RotationContext, the encoder and
// the local operations adapter. Check the exact control bytes and image tag.
fn legacy_control_bytes(
    image: &ProtectedImage,
    active: u64,
    pins: &[u64],
    key: &[u8; 32],
) -> Value {
    use ring::{hkdf, hmac};

    let label = b"switchyard/fixture/rotation-control/v1\0";
    let mut info = [label.as_slice(), b"SYE\x03\0\0\0\x07fixture", &[9; 32]].concat();
    info.extend_from_slice(&active.to_be_bytes());
    let fields = [info.as_slice()];
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, label).extract(key);
    let mac = hmac::Key::from(prk.expand(&fields, hmac::HMAC_SHA256).unwrap());

    let mut contents = active.to_be_bytes().to_vec();
    contents.push(1);
    contents.extend_from_slice(&image.id);
    contents.push(pins.len() as u8);
    for version in pins {
        contents.extend_from_slice(&version.to_be_bytes());
    }
    let tag = hmac::sign(&mac, &contents);
    contents.extend_from_slice(tag.as_ref());
    let claim = image_claim(image.id, &image.inventory, &image.records);
    hmac::verify(&mac, claim.as_ref(), &image.tag).unwrap();
    contents
}

struct VerifyOnly<'a>(&'a dyn RotationOperations);

impl WrappingOperations for VerifyOnly<'_> {
    fn wrap(
        &self,
        _: &WrappingContext<'_>,
        _: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        panic!("read-only recovery tried to wrap a new key")
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        data_key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        self.0.unwrap(context, wrapped, data_key)
    }
}

impl RotationOperations for VerifyOnly<'_> {
    fn sign_rotation(
        &self,
        _: &RotationContext<'_>,
        _: &[u8],
    ) -> Result<RotationTag, WrappingFailure> {
        panic!("read-only recovery tried to sign a replacement tag")
    }

    fn verify_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
        tag: &RotationTag,
    ) -> Result<(), WrappingFailure> {
        self.0.verify_rotation(context, bytes, tag)
    }
}

#[test]
fn mixed_version_files_reopen_in_both_directions_with_operation_only_custody() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let restored = root.path().join("restored");
    let mut keys = BTreeMap::from([
        (1, WrappingKey::test_key(1, &[1; 32]).unwrap()),
        (2, WrappingKey::test_key(2, &[2; 32]).unwrap()),
        (3, WrappingKey::test_key(3, &[3; 32]).unwrap()),
    ]);
    let mut local = FixtureStore::create_rotating_fjall(&source, scope(), &keys, 1).unwrap();
    let mut writes = WriteBatch::default();
    for n in 1..=5 {
        writes.push_put(vec![n], vec![n]);
    }
    local.apply(writes, resolve).unwrap();
    local.rotate_to(&keys, 2).unwrap();
    assert_eq!(local.rewrite_page(b"", resolve).unwrap().rewritten, 4);
    assert_eq!(versions(&local), [2, 2, 2, 2, 1]);
    let legacy_image = local.capture_protected_image(&keys).unwrap();
    let legacy_bytes = legacy_control_bytes(&legacy_image, 2, &[1, 2], &[2; 32]);
    assert_eq!(legacy_image.control, legacy_bytes);
    let original = rows(&local);
    let original_inventory = local.native().unwrap().fixture_inventory().unwrap();
    drop(local);

    let operations = FixtureKeyOperations(&keys);
    let mut store = FixtureStore::recover_rotating_fjall_with_provider(
        &source,
        scope(),
        &VerifyOnly(&operations),
        resolve,
    )
    .unwrap();
    assert_eq!(rows(&store), original);
    {
        let _prepared = store.prepare_rotation_activation(&operations).unwrap();
    }
    assert_eq!(
        store.native().unwrap().fixture_inventory().unwrap(),
        original_inventory
    );
    store
        .prepare_rotation_activation(&operations)
        .unwrap()
        .publish()
        .unwrap();
    store
        .release_protected_image_with_provider(&operations, legacy_image)
        .unwrap();
    store.rotate_to_with_provider(&operations, 3).unwrap();
    store
        .apply(WriteBatch::default().put(vec![6], vec![6]), resolve)
        .unwrap();
    let mut operations_image = store
        .capture_protected_image_with_provider(&operations)
        .unwrap();
    let canonical = legacy_control_bytes(&operations_image, 3, &[1, 2, 3], &[3; 32]);
    assert_eq!(operations_image.control, canonical);
    assert_eq!(&rows(&store)[..5], original);
    drop(store);

    let local = FixtureStore::recover_rotating_fjall(&source, scope(), &keys, resolve).unwrap();
    assert_eq!(local.active_wrapping_version().unwrap(), 3);
    assert_eq!(versions(&local), [2, 2, 2, 2, 1, 3]);
    assert_eq!(
        local.scan(b"", b"", 7, resolve).unwrap(),
        (1..=6).map(|n| (vec![n], vec![n])).collect::<Vec<_>>()
    );
    let restored_store = FixtureStore::restore_rotating_fjall(
        &restored,
        scope(),
        &keys,
        &operations_image,
        resolve,
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(rows(&restored_store), rows(&local));
    drop(restored_store);

    let rejected = root.path().join("rejected");
    operations_image.tag[0] ^= 1;
    assert!(matches!(
        FixtureStore::restore_rotating_fjall_with_provider(
            &rejected,
            scope(),
            &operations,
            &operations_image,
            resolve,
            |_| Ok(())
        ),
        Err(Error::Corrupt)
    ));
    assert!(!rejected.exists());
    let inventory = local.native().unwrap().fixture_inventory().unwrap();
    drop(local);

    let old = keys.remove(&1).unwrap();
    assert!(matches!(
        FixtureStore::recover_rotating_fjall_with_provider(
            &source,
            scope(),
            &VerifyOnly(&FixtureKeyOperations(&keys)),
            resolve,
        ),
        Err(Error::KeyUnavailable)
    ));
    keys.insert(1, old);
    let profile = rotating_scope(scope()).profile;
    let native = FjallStore::recover_envelope_fixture(&source, profile).unwrap();
    assert_eq!(native.fixture_inventory().unwrap(), inventory);
    let historical = inventory
        .iter()
        .find(|(key, _)| {
            key.strip_prefix(PROTECTED_FIXTURE_KEY_PREFIX)
                .is_some_and(|reference| KeyRef::decode(reference).unwrap().version == 1)
        })
        .unwrap();
    native
        .publish_fixture(
            WriteBatch::default().delete(historical.0.clone()),
            WriteBatch::default(),
        )
        .unwrap();
    drop(native);
    assert!(matches!(
        FixtureStore::recover_rotating_fjall_with_provider(
            &source,
            scope(),
            &VerifyOnly(&FixtureKeyOperations(&keys)),
            resolve,
        ),
        Err(Error::Corrupt)
    ));
    let native = FjallStore::recover_envelope_fixture(&source, profile).unwrap();
    let mut tampered = canonical;
    *tampered.last_mut().unwrap() ^= 1;
    native
        .publish_fixture(
            WriteBatch::default()
                .put(historical.0.clone(), historical.1.clone())
                .put(CONTROL.to_vec(), tampered.clone()),
            WriteBatch::default(),
        )
        .unwrap();
    drop(native);
    assert!(matches!(
        FixtureStore::recover_rotating_fjall_with_provider(
            &source,
            scope(),
            &VerifyOnly(&FixtureKeyOperations(&keys)),
            resolve,
        ),
        Err(Error::Corrupt)
    ));
    let native = FjallStore::recover_envelope_fixture(&source, profile).unwrap();
    let mut expected = inventory;
    expected
        .iter_mut()
        .find(|(key, _)| key == CONTROL)
        .unwrap()
        .1 = tampered;
    assert_eq!(native.fixture_inventory().unwrap(), expected);
}
