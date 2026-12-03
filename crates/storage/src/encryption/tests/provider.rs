use super::*;
use std::{cell::RefCell, path::Path};

const VERSION: u64 = 7;
const ADDRESS: &[u8] = b"protected-data";
const SECOND_ADDRESS: &[u8] = b"second-protected-data";
const ORIGINAL: &[u8] = b"existing original";
const NEW: &[u8] = b"new writer original";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Operation {
    Wrap,
    Unwrap,
}

struct Provider<'a> {
    key: &'a WrappingKey,
    refusal: Option<(Operation, WrappingFailure)>,
    refused_unwrap_id: Option<[u8; 32]>,
    substitute_unwrapped_key: bool,
    calls: RefCell<Vec<(Operation, [u8; 32])>>,
}

impl<'a> Provider<'a> {
    fn new(key: &'a WrappingKey) -> Self {
        Self {
            key,
            refusal: None,
            refused_unwrap_id: None,
            substitute_unwrapped_key: false,
            calls: RefCell::default(),
        }
    }

    fn check(
        &self,
        operation: Operation,
        context: &WrappingContext<'_>,
    ) -> Result<(), WrappingFailure> {
        let id = *context.data_key_id();
        self.calls.borrow_mut().push((operation, id));
        assert_eq!(context.version(), VERSION);
        assert_eq!(context.profile(), PROFILE);
        let mut expected = b"switchyard/fixture/wrap/v1\0SYE\x01\0\0\0\x07fixture".to_vec();
        expected.extend_from_slice(&[9; 32]);
        expected.extend_from_slice(&VERSION.to_be_bytes());
        expected.extend_from_slice(&id);
        if context.namespace() != "fixture"
            || context.store_id() != &[9; 32]
            || context.associated_data() != expected
        {
            return Err(WrappingFailure::Integrity);
        }
        if let Some((refused, failure)) = self.refusal
            && refused == operation
        {
            return Err(failure);
        }
        Ok(())
    }
}

impl WrappingOperations for Provider<'_> {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        data_key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        self.check(Operation::Wrap, context)?;
        WrappingOperations::wrap(self.key, context, data_key)
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        data_key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        self.check(Operation::Unwrap, context)?;
        if self.refused_unwrap_id.as_ref() == Some(context.data_key_id()) {
            return Err(WrappingFailure::Unavailable);
        }
        WrappingOperations::unwrap(self.key, context, wrapped, data_key)?;
        if self.substitute_unwrapped_key {
            data_key[0] ^= 1;
        }
        Ok(())
    }
}

fn write(store: &mut FixtureStore, value: &[u8]) -> Result<(), Error> {
    store.apply(WriteBatch::default().put(ADDRESS, value), |_| {
        Ok(Record::Journal)
    })
}

#[derive(Debug, Eq, PartialEq)]
struct Image {
    inventory: Vec<(Key, Value)>,
    rows: Vec<(Key, Value)>,
}

fn read_image(path: &Path) -> Image {
    let raw = FjallStore::recover_envelope_fixture(path, PROFILE).unwrap();
    Image {
        inventory: raw.fixture_inventory().unwrap(),
        rows: raw.scan_from(b"", b"", 32).unwrap(),
    }
}

fn recover(path: &Path, scope: Scope, provider: &Provider<'_>) -> Result<FixtureStore, Error> {
    FixtureStore::recover_fjall_with_provider(path, scope, VERSION, provider, |_| {
        Ok(Record::Journal)
    })
}

#[test]
fn injected_provider_creates_reopens_and_starts_a_distinct_writer_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let wrapping = WrappingKey::generate(VERSION).unwrap();
    let provider = Provider::new(&wrapping);
    let path = dir.path().join("provider-owned");
    let mut store =
        FixtureStore::create_fjall_with_provider(&path, scope(), VERSION, &provider).unwrap();
    write(&mut store, ORIGINAL).unwrap();
    drop(store);
    let calls = provider.calls.take();
    let [(Operation::Wrap, first)] = calls.as_slice() else {
        panic!("expected only the first wrap at create");
    };
    let before = read_image(&path);
    assert_eq!(before.inventory[0].1.len(), 48);
    assert_eq!(&before.rows[0].1[9..41], first);

    let mut store = recover(&path, scope(), &provider).unwrap();
    assert_eq!(
        store.read(Record::Journal, ADDRESS).unwrap().as_deref(),
        Some(ORIGINAL)
    );
    assert_eq!(provider.calls.take(), [(Operation::Unwrap, *first)]);
    assert!(matches!(write(&mut store, NEW), Err(Error::KeyUnavailable)));
    store.start_epoch_with_provider(VERSION, &provider).unwrap();
    let calls = provider.calls.take();
    let [(Operation::Unwrap, verified), (Operation::Wrap, second)] = calls.as_slice() else {
        panic!("expected only a key recheck and one new wrap at activation");
    };
    assert_eq!(first, verified);
    assert_ne!(first, second);
    write(&mut store, NEW).unwrap();
    drop(store);

    let after = read_image(&path);
    assert_eq!(after.inventory.len(), 2);
    assert!(after.inventory.contains(&before.inventory[0]));
    assert_eq!(&after.rows[0].1[9..41], second);
    assert_eq!(&after.rows[0].1[41..53], &[0; 12]);
    let legacy =
        FixtureStore::recover_fjall(&path, scope(), Some(&wrapping), |_| Ok(Record::Journal))
            .unwrap();
    assert_eq!(
        legacy.read(Record::Journal, ADDRESS).unwrap().as_deref(),
        Some(NEW)
    );
}

#[test]
fn provider_refusals_preserve_existing_ciphertext_and_inventory() {
    let dir = tempfile::tempdir().unwrap();
    let wrapping = WrappingKey::generate(VERSION).unwrap();
    let wrong = WrappingKey::generate(VERSION).unwrap();
    let good = Provider::new(&wrapping);
    let unavailable = Provider {
        refusal: Some((Operation::Unwrap, WrappingFailure::Unavailable)),
        ..Provider::new(&wrapping)
    };
    let bad_clear = Provider {
        substitute_unwrapped_key: true,
        ..Provider::new(&wrapping)
    };
    let no_write = Provider {
        refusal: Some((Operation::Wrap, WrappingFailure::Unavailable)),
        ..Provider::new(&wrapping)
    };
    let absent = dir.path().join("refused-create");
    assert!(matches!(
        FixtureStore::create_fjall_with_provider(&absent, scope(), VERSION, &no_write),
        Err(Error::KeyUnavailable)
    ));
    assert!(!absent.exists());

    let path = dir.path().join("compatible");
    let mut legacy = FixtureStore::create_fjall(&path, scope(), &wrapping).unwrap();
    write(&mut legacy, ORIGINAL).unwrap();
    drop(legacy);
    let mut legacy =
        FixtureStore::recover_fjall(&path, scope(), Some(&wrapping), |_| Ok(Record::Journal))
            .unwrap();
    legacy.start_epoch(&wrapping).unwrap();
    legacy
        .apply(WriteBatch::default().put(SECOND_ADDRESS, NEW), |_| {
            Ok(Record::Journal)
        })
        .unwrap();
    drop(legacy);
    let before = read_image(&path);
    assert_eq!(before.inventory.len(), 2);
    assert!(matches!(
        FixtureStore::recover_fjall_with_provider(&path, scope(), VERSION + 1, &good, |_| {
            Ok(Record::Journal)
        }),
        Err(Error::KeyUnavailable)
    ));
    assert!(good.calls.borrow().is_empty());
    assert!(matches!(
        recover(&path, scope(), &unavailable),
        Err(Error::KeyUnavailable)
    ));
    for provider in [Provider::new(&wrong), bad_clear] {
        assert!(matches!(
            recover(&path, scope(), &provider),
            Err(Error::Corrupt)
        ));
        let mut verified = recover(&path, scope(), &good).unwrap();
        assert!(matches!(
            verified.start_epoch_with_provider(VERSION, &provider),
            Err(Error::Corrupt)
        ));
        assert!(matches!(
            write(&mut verified, NEW),
            Err(Error::KeyUnavailable)
        ));
    }
    for foreign in [
        Scope::new("another-namespace".into(), [9; 32]).unwrap(),
        Scope::new("fixture".into(), [8; 32]).unwrap(),
    ] {
        assert!(matches!(
            recover(&path, foreign, &good),
            Err(Error::Corrupt)
        ));
    }
    let mut verified = recover(&path, scope(), &good).unwrap();
    let [first, second] = std::array::from_fn(|i| {
        let key = &before.inventory[i].0;
        KeyRef::decode(key.strip_prefix(PROTECTED_FIXTURE_KEY_PREFIX).unwrap())
            .unwrap()
            .id
    });
    let partial = Provider {
        refused_unwrap_id: Some(second),
        ..Provider::new(&wrapping)
    };
    assert!(matches!(
        verified.start_epoch_with_provider(VERSION, &partial),
        Err(Error::KeyUnavailable)
    ));
    assert_eq!(
        partial.calls.take(),
        [(Operation::Unwrap, first), (Operation::Unwrap, second)]
    );
    assert!(matches!(
        write(&mut verified, NEW),
        Err(Error::KeyUnavailable)
    ));
    drop(verified);
    assert_eq!(read_image(&path), before);

    let mut verified = recover(&path, scope(), &good).unwrap();
    assert!(matches!(
        verified.start_epoch_with_provider(VERSION, &no_write),
        Err(Error::KeyUnavailable)
    ));
    assert!(matches!(
        write(&mut verified, NEW),
        Err(Error::KeyUnavailable)
    ));
    assert_eq!(
        verified.read(Record::Journal, ADDRESS).unwrap().as_deref(),
        Some(ORIGINAL)
    );
    drop(verified);
    assert_eq!(read_image(&path), before);

    let ordinary_path = dir.path().join("ordinary");
    let plain = FjallStore::open(&ordinary_path).unwrap();
    plain
        .apply(WriteBatch::default().put(ADDRESS, ORIGINAL))
        .unwrap();
    drop(plain);
    good.calls.take();
    assert!(matches!(
        recover(&ordinary_path, scope(), &good),
        Err(Error::Storage(StorageError::UnsupportedStoreFormat {
            found: 3,
            expected: PROFILE,
        }))
    ));
    assert!(good.calls.borrow().is_empty());
    assert_eq!(
        FjallStore::open(&ordinary_path)
            .unwrap()
            .get(ADDRESS)
            .unwrap()
            .as_deref(),
        Some(ORIGINAL)
    );
}
