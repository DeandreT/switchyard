mod cold;

use super::*;
use crate::{
    ConsensusFjallStore, FjallStore, Key,
    durable::FORMAT_VERSION_KEY,
    encryption::{
        FixtureKeyOperations, FixtureStore, WrappingKey,
        tests::{assert_fixture_spaces, image as native_image},
    },
};

const ROWS: u32 = 4100;
const OWNERS: [(&[u8], &str, u64); 2] = [(b"z0", "orders", 1), (b"z1", "returns", 9)];

fn group() -> Group {
    Group::new("local".into(), [9; 32]).unwrap()
}

#[test]
fn planned_inventory_matches_native_control_and_single_put() {
    let scope = group().0;
    let ops = FixtureKeyOperations(&keys());
    let mut inventory = Inventory::default();
    for version in [1, 1, 2] {
        let mut expected = inventory.entries.clone();
        let offset = expected.len() + REF_BYTES;
        let plan = inventory.plan(&scope, &ops, version).unwrap();
        // Use the very same randomized epoch and wrap in the original layout.
        expected.extend_from_slice(&plan.writer.reference.encode());
        expected.extend_from_slice(&plan.control[offset..offset + size_of::<WrappedDataKey>()]);
        let tag = ops
            .sign_rotation(&RotationContext::new(&scope, version), &expected)
            .unwrap();
        expected.extend_from_slice(&tag);
        assert_eq!(plan.control, expected);
        let (writer, batch) = plan.into_batch();
        assert_eq!(batch, WriteBatch::default().put(CONTROL, expected.clone()));
        (inventory, _) =
            Inventory::recover(&scope, &ops, &expected, Intent::Resume(version)).unwrap();
        assert!(inventory.keys[&writer.reference].same_key(&writer.key));
    }
}

pub(super) fn keys() -> BTreeMap<u64, WrappingKey> {
    BTreeMap::from([
        (1, WrappingKey::test_key(1, &[7; 32]).unwrap()),
        (2, WrappingKey::test_key(2, &[8; 32]).unwrap()),
    ])
}

fn address(n: u32) -> Key {
    let mut key = vec![b'a'];
    key.extend_from_slice(&n.to_be_bytes());
    key
}

fn payload(n: u32) -> Value {
    format!("private test value {n:08}").into_bytes()
}

// Private physical test addresses only. Runtime sorts before both owners.
fn resolve(reader: &Reader, key: &[u8]) -> Result<Binding, Error> {
    if OWNERS.iter().any(|(location, _, _)| *location == key) {
        return Ok(Binding::Catalog);
    }
    let [b'a', _, _, _, selector] = key else {
        return Err(Error::Address);
    };
    let (location, owner, _) = OWNERS[usize::from(*selector % 2)];
    let bytes = reader.catalog(location)?.ok_or(Error::Address)?;
    let generation = u64::from_be_bytes(bytes.try_into().map_err(|_| Error::Address)?);
    Ok(Binding::Queue {
        owner: owner.into(),
        target: if selector & 2 == 0 {
            owner.into()
        } else {
            format!("{owner}/$deadletterqueue")
        },
        generation,
    })
}

fn seed(path: &Path, count: u32) -> Store {
    let mut store = Store::create(path, group(), &FixtureKeyOperations(&keys()), 1).unwrap();
    let mut catalog = WriteBatch::default();
    for (key, _, generation) in OWNERS {
        catalog.push_put(key, generation.to_be_bytes());
    }
    store.apply(catalog, resolve).unwrap();
    for start in (0..count).step_by(BATCH) {
        let mut batch = WriteBatch::default();
        for n in start..count.min(start + BATCH as u32) {
            batch.push_put(address(n), payload(n));
        }
        store.apply(batch, resolve).unwrap();
    }
    store
}

fn reopen(path: &Path) -> Result<Store, Error> {
    with_intent(path, Intent::Resume(1))
}

fn with_intent(path: &Path, intent: Intent) -> Result<Store, Error> {
    Store::reopen(
        path,
        group(),
        &FixtureKeyOperations(&keys()),
        intent,
        resolve,
        |_, _| Ok(()),
    )
}

type Entries = Vec<(Key, Value)>;

pub(super) fn image(path: &Path) -> (Entries, Entries) {
    let mut spaces = native_image(path);
    assert_eq!(spaces.len(), 2);
    (
        spaces.remove("meta").unwrap(),
        spaces.remove("records").unwrap(),
    )
}

#[test]
#[ignore = "selected by the historical-version cold-reopen parent"]
fn cold_reader() {
    let path = std::env::var_os(cold::READER).expect("cold reader requires its parent fixture");
    let mut next = 0;
    let mut store = Store::reopen(
        Path::new(&path),
        group(),
        &FixtureKeyOperations(&keys()),
        Intent::Rotate { active: 1, next: 2 },
        resolve,
        |key, value| {
            if next < ROWS {
                assert_eq!(key, address(next));
                assert_eq!(value, payload(next));
            } else {
                let (location, _, generation) = OWNERS[(next - ROWS) as usize];
                assert_eq!(key, location);
                assert_eq!(value, generation.to_be_bytes());
            }
            next += 1;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(next, ROWS + 2);
    store
        .apply(
            WriteBatch::default().put(address(ROWS), payload(ROWS)),
            resolve,
        )
        .unwrap();
}

#[test]
fn multiple_batches_cold_reopen_and_exact_historical_versions() {
    let mut dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    drop(seed(path, ROWS));
    let before = image(path);
    assert_eq!(before.1.len(), ROWS as usize + 2);
    for (n, (key, frame)) in before.1.iter().enumerate() {
        let plain = if n < ROWS as usize {
            assert_eq!(*key, address(n as u32));
            payload(n as u32)
        } else {
            OWNERS[n - ROWS as usize].2.to_be_bytes().to_vec()
        };
        assert_eq!(frame.len(), plain.len() + OVERHEAD);
        // The public version and counter can equal an eight-byte generation.
        let ciphertext = &frame[57..]; // v1 header
        assert!(
            !ciphertext
                .windows(plain.len())
                .any(|window| window == plain)
        );
    }
    cold::run(&mut dir);
    let path = dir.path();
    // A successful process exit alone could also mean the filter ran no tests.
    let after = image(path);
    assert_eq!(after.1.len(), before.1.len() + 1);
    assert_eq!(&after.1[..ROWS as usize], &before.1[..ROWS as usize]);
    assert_ne!(&after.1[0].1[1..41], &after.1[ROWS as usize].1[1..41]);
    for missing in [1, 2] {
        let mut available = keys();
        available.remove(&missing);
        assert!(matches!(
            Store::reopen(
                path,
                group(),
                &FixtureKeyOperations(&available),
                Intent::Resume(2),
                resolve,
                |_, _| Ok(())
            ),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(image(path), after);
    }
    let store = with_intent(path, Intent::Resume(2)).unwrap();
    assert_eq!(store.reader.inventory.keys.len(), 2);
    let current = store.reader.writer.as_ref().unwrap().reference;
    assert_eq!(current.version, 2);
    assert!(!store.reader.inventory.keys.contains_key(&current));
}

#[test]
fn fresh_only_and_scoped_even_without_records() {
    assert!(Group::new("local".into(), [0; 32]).is_err());
    let operations = FixtureKeyOperations(&keys());
    for empty in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        assert!(reopen(path).is_err());
        if empty {
            drop(Store::create(path, group(), &operations, 1).unwrap());
        } else {
            drop(seed(path, 4));
        }
        let before = image(path);
        assert!(matches!(
            Store::create(path, group(), &operations, 1),
            Err(Error::NotFresh)
        ));
        for wrong in [
            Group::new("other".into(), [9; 32]),
            Group::new("local".into(), [8; 32]),
        ] {
            assert!(matches!(
                Store::reopen(
                    path,
                    wrong.unwrap(),
                    &operations,
                    Intent::Resume(1),
                    resolve,
                    |_, _| Ok(())
                ),
                Err(Error::Corrupt)
            ));
        }
        assert!(FjallStore::open(path).is_err());
        assert!(ConsensusFjallStore::open(path).is_err());
        for scope in [
            Scope::new("local".into(), [9; 32]).unwrap(),
            Scope::new("local".into(), [9; 32])
                .unwrap()
                .with_protected_indexes(),
            Scope::new("local".into(), [9; 32])
                .unwrap()
                .with_protected_application(),
        ] {
            assert!(
                FixtureStore::recover_fjall_with_provider(path, scope, 1, &operations, |_| Ok(
                    Record::Owner
                ))
                .is_err()
            );
        }
        assert!(
            FixtureStore::recover_rotating_fjall_with_provider(
                path,
                Scope::new("local".into(), [9; 32])
                    .unwrap()
                    .with_protected_application(),
                &operations,
                |_| Ok(Record::Owner)
            )
            .is_err()
        );
        assert_eq!(before, image(path));
        drop(reopen(path).unwrap());
    }
}

#[test]
fn authenticated_but_changed_owner_invalidates_earlier_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut store = seed(path, 4);
    // Inject a valid but stale catalog/runtime pairing through the physical
    // test seam, without going through any domain admission path.
    store
        .apply(
            WriteBatch::default().put(b"z1", 10_u64.to_be_bytes()),
            resolve,
        )
        .unwrap();
    drop(store);
    let before = image(path);
    assert!(matches!(reopen(path), Err(Error::Corrupt)));
    assert_eq!(image(path), before);
}

#[test]
fn corruption_or_failed_logical_validation_never_publishes_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    drop(seed(path, 9));
    let pristine = image(path);
    assert!(matches!(
        Store::reopen(
            path,
            group(),
            &FixtureKeyOperations(&keys()),
            Intent::Resume(1),
            resolve,
            |key, _| {
                if key == b"z1" {
                    Err(Error::Address)
                } else {
                    Ok(())
                }
            }
        ),
        Err(Error::Address)
    ));
    assert_eq!(pristine, image(path));
    let mut bad_tag = pristine.0[1].1.clone();
    *bad_tag.last_mut().unwrap() ^= 1;
    let mut bad_frame = pristine.1[8].1.clone();
    *bad_frame.last_mut().unwrap() ^= 1;
    for (metadata, key, replacement) in [
        (true, CONTROL.to_vec(), None),
        (true, CONTROL.to_vec(), Some(bad_tag)),
        (true, b"unexpected".to_vec(), Some(vec![])),
        (false, address(8), Some(bad_frame)),
        (false, address(8), Some(payload(8))),
        (false, b"z0".to_vec(), None),
        (
            true,
            FORMAT_VERSION_KEY.to_vec(),
            Some(super::super::PROFILE.to_be_bytes().to_vec()),
        ),
    ] {
        let update = |value: Option<Value>| {
            let db =
                fjall::Database::recover(fjall::Database::builder(path).into_config()).unwrap();
            assert_fixture_spaces(&db);
            let name = if metadata { "meta" } else { "records" };
            let space = db
                .keyspace(name, fjall::KeyspaceCreateOptions::default)
                .unwrap();
            let mut batch = db.batch().durability(Some(fjall::PersistMode::SyncAll));
            match value {
                Some(value) => batch.insert(&space, key.clone(), value),
                None => batch.remove(&space, key.clone()),
            }
            batch.commit().unwrap();
        };
        update(replacement);
        let damaged = image(path);
        assert!(reopen(path).is_err());
        assert_eq!(image(path), damaged);
        let entries = if metadata { &pristine.0 } else { &pristine.1 };
        update(
            entries
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.clone()),
        );
    }
    assert_eq!(image(path), pristine);
}

#[test]
fn batch_limits_and_unsupported_addresses_leave_no_partial_effects() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = seed(dir.path(), 0);
    for unsupported in [b"raw-id".as_slice(), b"session", b"log"] {
        let batch = WriteBatch::default()
            .put(address(0), payload(0))
            .delete(unsupported);
        assert!(matches!(store.apply(batch, resolve), Err(Error::Address)));
    }
    let mut large = WriteBatch::default();
    for n in 0..=BATCH {
        large.push_put(address(n as u32), vec![]);
    }
    assert!(matches!(store.apply(large, resolve), Err(Error::Limit)));
    let oversized = WriteBatch::default()
        .put(address(0), vec![1; MAX_VALUE])
        .put(address(1), vec![2; MAX_VALUE]);
    assert!(matches!(store.apply(oversized, resolve), Err(Error::Limit)));
    assert!(store.reader.native.get(&address(0)).unwrap().is_none());
    store
        .apply(WriteBatch::default().put(address(0), payload(0)), resolve)
        .unwrap();
    let frame = store.reader.native.get(&address(0)).unwrap().unwrap();
    // Two catalog puts plus four allocations in rejected batches.
    assert_eq!(&frame[45..53], &6_u64.to_be_bytes());
    store.retired = true;
    assert!(matches!(
        store.apply(WriteBatch::default().delete(address(0)), resolve),
        Err(Error::Retired)
    ));
}

#[test]
fn complete_inventory_above_legacy_limit_and_capacity_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let operations = FixtureKeyOperations(&keys());
    let Group(scope) = group();
    let native = ProtectedNative::create(path, &scope).unwrap();
    // Stage a valid full inventory without hundreds of directory reopens.
    let mut entries = Vec::new();
    for _ in 0..EPOCHS {
        let (epoch, wrapped) = new_epoch(&operations, &scope, 1, |_| false).unwrap();
        entries.extend_from_slice(&epoch.reference.encode());
        entries.extend_from_slice(&wrapped);
    }
    let tag = operations
        .sign_rotation(&RotationContext::new(&scope, 1), &entries)
        .unwrap();
    entries.extend_from_slice(&tag);
    native
        .persist_fixture_key(CONTROL.to_vec(), entries.clone())
        .unwrap();
    drop(native);
    assert_eq!(
        Inventory::recover(&scope, &operations, &entries, Intent::Resume(1))
            .unwrap()
            .0
            .keys
            .len(),
        EPOCHS
    );
    let before = image(path);
    assert!(matches!(reopen(path), Err(Error::Limit)));
    assert_eq!(image(path), before);
}

#[test]
fn only_explicit_forward_rotation_can_change_active_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    drop(seed(path, 4));
    let before = image(path);
    for intent in [
        Intent::Resume(2),
        Intent::Rotate { active: 2, next: 3 },
        Intent::Rotate { active: 1, next: 1 },
    ] {
        assert!(matches!(
            with_intent(path, intent),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(image(path), before);
    }
    drop(with_intent(path, Intent::Rotate { active: 1, next: 2 }).unwrap());
    let after = image(path);
    assert_ne!(before.0, after.0);
    assert_eq!(before.1, after.1);
    for intent in [Intent::Resume(1), Intent::Rotate { active: 2, next: 1 }] {
        assert!(matches!(
            with_intent(path, intent),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(image(path), after);
    }
    drop(with_intent(path, Intent::Resume(2)).unwrap());
}

#[test]
fn native_inputs_over_limits_refuse_before_copy_or_publication() {
    for (metadata, key, size) in [
        (
            true,
            CONTROL.to_vec(),
            ENTRY * EPOCHS + size_of::<RotationTag>() + 1,
        ),
        (false, address(0), MAX_VALUE + OVERHEAD + 1),
        (false, b"z0".to_vec(), MAX_VALUE + OVERHEAD + 1),
        (false, vec![b'a'; MAX_KEY + 1], OVERHEAD),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let store = seed(path, 1);
        let replacement = WriteBatch::default().put(key, vec![0; size]);
        let native = &store.reader.native;
        if metadata {
            native
                .publish_fixture(replacement, WriteBatch::default())
                .unwrap();
        } else {
            native
                .publish_fixture(WriteBatch::default(), replacement)
                .unwrap();
        }
        let control = native.namespace_control(CONTROL).unwrap();
        drop(store);
        assert!(matches!(reopen(path), Err(Error::Corrupt | Error::Limit)));
        let native = ProtectedNative::recover(path, &group().0).unwrap();
        assert_eq!(native.namespace_control(CONTROL).unwrap(), control);
    }
}
