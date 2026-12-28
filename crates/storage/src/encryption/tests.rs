use super::*;
use crate::FjallStore;

mod native;
mod provider;

fn scope() -> Scope {
    Scope::new("fixture".into(), [9; 32]).unwrap()
}

fn entity(owner: &str, generation: u64) -> Record<'_> {
    Record::Entity(Entity {
        target: "orders/$deadletterqueue",
        owner,
        kind: EntityKind::Queue,
        generation,
    })
}

#[test]
fn scope_and_address_bind_empty_markers_and_aborted_allocations_are_burned() {
    let key = WrappingKey::generate(1).unwrap();
    let mut store = FixtureStore::memory(scope(), &key).unwrap();
    let bad = WriteBatch::default()
        .put(b"a".to_vec(), b"never".to_vec())
        .put(b"b".to_vec(), vec![]);
    assert!(matches!(
        store.apply(bad, |key| {
            if key == b"b" {
                Err(Error::Address)
            } else {
                Ok(entity("orders", 7))
            }
        }),
        Err(Error::Address)
    ));
    assert_eq!(store.ciphertext(b"a").unwrap(), None);
    let batch = WriteBatch::default().put(b"a".to_vec(), Vec::new());
    store.apply(batch, |_| Ok(entity("orders", 7))).unwrap();
    let frame = store.ciphertext(b"a").unwrap().unwrap();
    assert_eq!(frame.len(), OVERHEAD);
    assert_eq!(&frame[41..53], &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert_eq!(store.read(entity("orders", 7), b"a").unwrap(), Some(vec![]));
    for address in [
        Record::Owner,
        Record::Entity(Entity {
            target: "orders",
            owner: "orders",
            kind: EntityKind::Queue,
            generation: 7,
        }),
        Record::Entity(Entity {
            target: "orders/$deadletterqueue",
            owner: "orders",
            kind: EntityKind::Topic,
            generation: 7,
        }),
        entity("foreign", 7),
        entity("orders", 8),
    ] {
        assert!(matches!(store.read(address, b"a"), Err(Error::Corrupt)));
    }
    let oversized = WriteBatch::default().put(b"large".to_vec(), vec![0; MAX_VALUE + 1]);
    assert!(matches!(
        store.apply(oversized, |_| Ok(Record::Clock)),
        Err(Error::Limit)
    ));
    assert_eq!(store.ciphertext(b"a").unwrap(), Some(frame));
    assert_eq!(store.ciphertext(b"large").unwrap(), None);
}

#[test]
fn durable_inventory_and_corruption_refuse_without_logical_writes() {
    let dir = tempfile::tempdir().unwrap();
    let key = WrappingKey::generate(1).unwrap();
    let mut store = FixtureStore::create_fjall(dir.path(), scope(), &key).unwrap();
    let batch = WriteBatch::default()
        .put(b"a".to_vec(), b"redacted fixture payload".to_vec())
        .put(b"b".to_vec(), vec![]);
    store.apply(batch.clone(), |_| Ok(Record::Clock)).unwrap();
    let first = store.ciphertext(b"a").unwrap().unwrap();
    let second = store.ciphertext(b"b").unwrap().unwrap();
    drop(store);

    let wrong = WrappingKey::generate(1).unwrap();
    let absent_version = WrappingKey::generate(2).unwrap();
    for (wrapping, expected) in [
        (None, "required fixture key version is unavailable"),
        (
            Some(&absent_version),
            "required fixture key version is unavailable",
        ),
        (
            Some(&wrong),
            "protected fixture integrity or record framing failure",
        ),
    ] {
        let result =
            FixtureStore::recover_fjall(dir.path(), scope(), wrapping, |_| Ok(Record::Clock));
        assert!(matches!(result, Err(err) if err.to_string() == expected));
    }
    for different_scope in [
        Scope::new("wrong".into(), [9; 32]).unwrap(),
        Scope::new("fixture".into(), [8; 32]).unwrap(),
    ] {
        assert!(matches!(
            FixtureStore::recover_fjall(dir.path(), different_scope, Some(&key), |_| Ok(
                Record::Clock
            )),
            Err(Error::Corrupt)
        ));
    }
    assert!(matches!(
        FjallStore::open(dir.path()),
        Err(StorageError::UnsupportedStoreFormat {
            found: PROFILE,
            expected: 3
        })
    ));
    assert!(matches!(
        crate::ConsensusFjallStore::open(dir.path()),
        Err(StorageError::UnsupportedStoreFormat { found: PROFILE, .. })
            | Err(StorageError::CorruptMetadata { .. })
    ));

    let mut reopened =
        FixtureStore::recover_fjall(dir.path(), scope(), Some(&key), |_| Ok(Record::Clock))
            .unwrap();
    assert_eq!(reopened.ciphertext(b"a").unwrap(), Some(first.clone()));
    assert_eq!(reopened.ciphertext(b"b").unwrap(), Some(second.clone()));
    assert!(matches!(
        reopened.apply(batch.clone(), |_| Ok(Record::Clock)),
        Err(Error::KeyUnavailable)
    ));
    reopened.start_epoch(&key).unwrap();
    reopened.apply(batch, |_| Ok(Record::Clock)).unwrap();
    let new_frame = reopened.ciphertext(b"a").unwrap().unwrap();
    assert_ne!(&new_frame[9..41], &first[9..41]);
    assert_eq!(&first[41..53], &[0; 12]);
    assert_eq!(&new_frame[41..53], &[0; 12]);
    // The encrypted payload, unlike its tag, is independent of the changed AAD.
    // With identical plaintext and nonce the two writer keys must not yield
    // the same ciphertext.
    assert_ne!(
        &new_frame[57..new_frame.len() - 16],
        &first[57..first.len() - 16]
    );
    drop(reopened);

    let mut modified = first.clone();
    *modified.last_mut().unwrap() ^= 1;
    let mut unknown = first.clone();
    unknown[0] = 2;
    let mut unrelated_key = first.clone();
    unrelated_key[9] ^= 1;
    for (name, bytes) in [
        ("swap", second),
        ("tag", modified),
        ("version", unknown),
        ("unknown key", unrelated_key),
        ("plaintext", b"not an envelope".to_vec()),
    ] {
        let raw = ProtectedNative::recover(dir.path(), &scope()).unwrap();
        raw.apply(WriteBatch::default().put(b"a".to_vec(), bytes.clone()))
            .unwrap();
        let inventory = raw.fixture_inventory().unwrap();
        drop(raw);
        let result =
            FixtureStore::recover_fjall(dir.path(), scope(), Some(&key), |_| Ok(Record::Clock));
        if name == "version" {
            assert!(matches!(result, Err(Error::EnvelopeVersion)));
        } else {
            assert!(matches!(result, Err(Error::Corrupt)), "{name}");
        }
        let raw = ProtectedNative::recover(dir.path(), &scope()).unwrap();
        assert_eq!(raw.get(b"a").unwrap(), Some(bytes));
        assert_eq!(raw.fixture_inventory().unwrap(), inventory);
    }
}

#[test]
fn unprotected_directory_is_neither_adopted_nor_modified() {
    let dir = tempfile::tempdir().unwrap();
    let ordinary = FjallStore::open(dir.path()).unwrap();
    let plaintext = b"ordinary plaintext fixture".to_vec();
    ordinary
        .apply(WriteBatch::default().put(b"a".to_vec(), plaintext.clone()))
        .unwrap();
    drop(ordinary);
    let key = WrappingKey::generate(1).unwrap();
    assert!(matches!(
        FixtureStore::create_fjall(dir.path(), scope(), &key),
        Err(Error::NotFresh)
    ));
    assert!(matches!(
        FixtureStore::recover_fjall(dir.path(), scope(), Some(&key), |_| Ok(Record::Clock)),
        Err(Error::Storage(StorageError::UnsupportedStoreFormat {
            found: 3,
            expected: PROFILE
        }))
    ));
    let ordinary = FjallStore::open(dir.path()).unwrap();
    assert_eq!(ordinary.get(b"a").unwrap(), Some(plaintext));
}

#[test]
fn ordinary_open_cannot_adopt_a_relabelled_or_unmarked_protected_directory() {
    use crate::durable::{FORMAT_VERSION_KEY, PROTECTED_FIXTURE_KEY_PREFIX, recover_existing};

    let dir = tempfile::tempdir().unwrap();
    let key = WrappingKey::generate(1).unwrap();
    let mut fixture = FixtureStore::create_fjall(dir.path(), scope(), &key).unwrap();
    let journal_key = b"\xF0protected-fixture";
    fixture
        .apply(
            WriteBatch::default().put(journal_key.to_vec(), b"isolated original".to_vec()),
            |_| Ok(Record::Journal),
        )
        .unwrap();
    let ciphertext = fixture.ciphertext(journal_key).unwrap().unwrap();
    drop(fixture);
    for marker in [Some(crate::STORE_FORMAT_V3.to_be_bytes()), None] {
        let (db, meta, records) = recover_existing(dir.path()).unwrap();
        let mut batch = db.batch().durability(Some(fjall::PersistMode::SyncAll));
        match marker {
            Some(bytes) => batch.insert(&meta, FORMAT_VERSION_KEY, bytes.to_vec()),
            None => batch.remove(&meta, FORMAT_VERSION_KEY),
        }
        batch.commit().unwrap();
        let inventory = meta
            .prefix(PROTECTED_FIXTURE_KEY_PREFIX)
            .map(|guard| guard.into_inner().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(inventory.len(), 1);
        drop((db, meta, records));

        assert!(matches!(
            FjallStore::open(dir.path()),
            Err(StorageError::CorruptMetadata { .. })
        ));
        let (db, meta, records) = recover_existing(dir.path()).unwrap();
        assert_eq!(
            meta.get(FORMAT_VERSION_KEY)
                .unwrap()
                .map(|bytes| bytes.to_vec()),
            marker.map(|bytes| bytes.to_vec())
        );
        assert_eq!(
            meta.prefix(PROTECTED_FIXTURE_KEY_PREFIX)
                .map(|guard| guard.into_inner().unwrap())
                .collect::<Vec<_>>(),
            inventory
        );
        assert_eq!(
            records.get(journal_key).unwrap().unwrap().to_vec(),
            ciphertext
        );
        assert_eq!(records.iter().count(), 1);
        drop((db, meta, records));
    }
}
