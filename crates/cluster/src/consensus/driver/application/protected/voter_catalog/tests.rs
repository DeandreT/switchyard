use super::*;
mod decisions;
pub(super) mod genesis;
pub(super) mod stopped;
use crate::consensus::Voter;
use domain::{EntityPath, NamespaceName, QueueCounters, Timestamp, keys};
use std::{cell::RefCell, collections::BTreeMap, io::Read};
use storage::encryption::{
    FixtureKeyOperations, RotationContext, RotationTag, WrappedDataKey, WrappingContext,
    WrappingFailure, WrappingKey, WrappingOperations,
};

const FORMAT: &[u8] = b"format_version";
const CONTROL: &[u8] = b"switchyard/fixture/key/namespace/v1";
const INDEX: &[u8] = b"\xf3switchyard/index-epoch\0";
const PROFILE: [u8; 4] = 0x5359_4603_u32.to_be_bytes();

thread_local! {
    pub(super) static FETCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn identity(group: &str, namespace: &str) -> ConsensusIdentity {
    ConsensusIdentity::new(
        "fixture".into(),
        group.into(),
        NamespaceName::new(namespace).unwrap(),
        [1, 2, 3].map(|id| Voter {
            id,
            endpoint: ([127, 0, 0, 1], 9000 + id as u16).into(),
        }),
    )
    .unwrap()
}

struct Expected {
    identity: ConsensusIdentity,
    local: u64,
    active: u64,
    index: GroupIndexSecret,
    keys: BTreeMap<u64, WrappingKey>,
}

impl Expected {
    fn new(local: u64) -> Self {
        Self {
            identity: identity("catalog", "warehouse"),
            local,
            active: 2,
            index: GroupIndexSecret::from_key_material(11, &[42; 32]).unwrap(),
            keys: BTreeMap::from([
                (1, WrappingKey::test_key(1, &[7; 32]).unwrap()),
                (2, WrappingKey::test_key(2, &[8; 32]).unwrap()),
            ]),
        }
    }
}

#[derive(PartialEq)]
enum Request {
    Verify(u64),
    Unwrap(u64),
}

struct Probe<'a> {
    compete: Option<&'a Path>,
    expected: &'a Expected,
    requests: RefCell<Vec<Request>>,
}

fn recover(path: &Path) -> fjall::Result<Database> {
    Database::recover(Database::builder(path).into_config())
}

impl WrappingOperations for Probe<'_> {
    fn wrap(
        &self,
        _: &WrappingContext<'_>,
        _: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        panic!("inspection attempted to wrap a successor")
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        out: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        if let Some(path) = self.compete {
            assert!(matches!(recover(path), Err(fjall::Error::Locked)));
        }
        self.requests
            .borrow_mut()
            .push(Request::Unwrap(context.version()));
        FixtureKeyOperations(&self.expected.keys).unwrap(context, wrapped, out)
    }
}

impl RotationOperations for Probe<'_> {
    fn sign_rotation(
        &self,
        _: &RotationContext<'_>,
        _: &[u8],
    ) -> Result<RotationTag, WrappingFailure> {
        panic!("inspection attempted to sign a successor")
    }

    fn verify_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
        tag: &RotationTag,
    ) -> Result<(), WrappingFailure> {
        self.requests
            .borrow_mut()
            .push(Request::Verify(context.version()));
        FixtureKeyOperations(&self.expected.keys).verify_rotation(context, bytes, tag)
    }
}

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
type Logical = BTreeMap<String, Rows>;

fn snapshot(path: &Path) -> Logical {
    let db = recover(path).unwrap();
    db.list_keyspace_names()
        .into_iter()
        .map(|name| {
            let name = std::str::from_utf8(name.as_bytes()).unwrap().to_owned();
            let rows = db
                .keyspace(&name, KeyspaceCreateOptions::default)
                .unwrap()
                .iter()
                .map(|guard| {
                    let (key, value) = guard.into_inner().unwrap();
                    (key.to_vec(), value.to_vec())
                })
                .collect();
            (name, rows)
        })
        .collect()
}

fn seed(image: &Logical) -> tempfile::TempDir {
    seed_with_layout(image, false)
}

fn seed_with_layout(image: &Logical, separated: bool) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::builder(dir.path()).open().unwrap();
    for (name, rows) in image {
        let space = db
            .keyspace(name, || {
                let options = separated
                    .then(|| fjall::KvSeparationOptions::default().separation_threshold(32));
                KeyspaceCreateOptions::default().with_kv_separation(options)
            })
            .unwrap();
        for (key, value) in rows {
            space.insert(key.as_slice(), value.as_slice()).unwrap();
        }
        if separated {
            space.rotate_memtable_and_wait().unwrap();
            assert!(space.is_kv_separated() && space.blob_file_count() > 0);
        }
    }
    db.persist(fjall::PersistMode::SyncAll).unwrap();
    dir
}

#[test]
fn separated_control_and_head_sizes_gate_fetch_in_both_modes() {
    // Fixed V1 header and tag. These are native fetch boundaries only;
    // the dummy frames cannot establish authenticated contents.
    const OVERHEAD: usize = 57 + 16;
    let ns = NamespaceName::new("warehouse").unwrap();
    let head = keys::entity_metadata(&ns, &EntityPath::new("orders").unwrap());
    for (key, min, max) in [
        (head, 4, 32),
        (INDEX.to_vec(), 40, 40),
        (keys::clock(), 2, 11),
    ] {
        for size in [min - 1, min, max + 1]
            .into_iter()
            .chain((max != min).then_some(max))
        {
            let meta = Rows::from([
                (FORMAT.to_vec(), PROFILE.to_vec()),
                (CONTROL.to_vec(), vec![0; 120]),
            ]);
            let records = Rows::from([(key.clone(), vec![0; OVERHEAD + size])]);
            let image = Logical::from([("meta".into(), meta), ("records".into(), records)]);
            let dir = seed_with_layout(&image, true);
            for mode in [Inspection::CatalogOnly, Inspection::Stopped] {
                FETCHES.set(0);
                let result = enumerate(dir.path(), mode);
                if (min..=max).contains(&size) {
                    assert!(result.is_ok());
                    assert_eq!(FETCHES.get(), 3);
                } else {
                    assert!(matches!(result, Err(Error::Limit)));
                    assert_eq!(FETCHES.get(), 2);
                }
            }
            assert!(snapshot(dir.path()) == image);
        }
    }
}

#[test]
fn separated_values_are_refused_before_fetch_on_both_scans() {
    let expected = Expected::new(1);
    for (marker, inventory_len, fetches) in [
        (vec![0; 512], 120, 0),
        (PROFILE.to_vec(), 32 * 1024, 0),
        (PROFILE.to_vec(), 120, 3),
    ] {
        // Both metadata sizes must pass before either get. With valid sizes
        // only the two metadata values and the first small frame are fetched.
        let meta = Rows::from([
            (FORMAT.to_vec(), marker),
            (CONTROL.to_vec(), vec![0; inventory_len]),
        ]);
        let records = Rows::from([(keys::clock(), vec![0; 80]), (INDEX.to_vec(), vec![0; 512])]);
        let image = Logical::from([("meta".into(), meta), ("records".into(), records)]);
        let dir = seed_with_layout(&image, true);
        let path = dir.path();
        assert!(snapshot(path) == image);
        FETCHES.set(0);
        let result = inspect(
            path,
            &expected.identity,
            1,
            &FixtureKeyOperations(&expected.keys),
            2,
            &expected.index,
        );
        if fetches == 0 {
            assert!(matches!(
                result,
                Err(Error::Corrupt | Error::EnvelopeVersion)
            ));
        } else {
            assert!(matches!(result, Err(Error::Limit)));
        }
        assert_eq!(FETCHES.get(), fetches);
        assert!(snapshot(path) == image);
    }
}

fn check(image: &Logical, expected: &Expected) -> Result<Catalog, Error> {
    inspect_fixture(image, expected, false)
}

fn inspect_fixture(image: &Logical, expected: &Expected, compete: bool) -> Result<Catalog, Error> {
    let (result, requests) = run_fixture(image, expected, compete);
    let complete = [Request::Verify(2), Request::Unwrap(1), Request::Unwrap(2)];
    assert!(complete.starts_with(&requests));
    if result.is_ok() {
        assert!(requests == complete);
    }
    result
}

fn run_fixture(
    image: &Logical,
    expected: &Expected,
    compete: bool,
) -> (Result<Catalog, Error>, Vec<Request>) {
    let dir = seed(image);
    let path = dir.path();
    let probe = Probe {
        compete: compete.then_some(path),
        expected,
        requests: RefCell::default(),
    };
    let run = || {
        inspect(
            path,
            &expected.identity,
            expected.local,
            &probe,
            expected.active,
            &expected.index,
        )
    };
    if compete {
        let _competing = recover(path).unwrap();
        assert!(run().is_err());
        assert!(probe.requests.borrow().is_empty());
    }
    assert!(&snapshot(path) == image);
    let result = run();
    // Reacquisition proves release on both paths. Compare all logical bytes,
    // without printing ciphertext on failure. Native journal I/O is allowed.
    assert!(&snapshot(path) == image);
    (result, probe.requests.into_inner())
}

#[test]
fn noncreating_recovery_refuses_missing_or_extra_keyspaces() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    let expected = Expected::new(1);
    for path in [missing.as_path(), dir.path()] {
        assert!(
            inspect(
                path,
                &expected.identity,
                1,
                &FixtureKeyOperations(&expected.keys),
                2,
                &expected.index
            )
            .is_err()
        );
    }
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    for names in [
        vec!["meta"],
        vec!["records"],
        vec!["meta", "records", "foreign"],
    ] {
        let image = names
            .into_iter()
            .map(|name| (name.to_owned(), Rows::new()))
            .collect();
        assert!(check(&image, &expected).is_err());
    }
}

// Fixed positions only. No input-controlled key, directory, count or write
// destination. Both the whole transfer and each slice are bounded.
fn transfer(name: &str, limit: u64) -> Vec<u8> {
    let dir = std::path::PathBuf::from(std::env::var_os("SWITCHYARD_CATALOG_HANDOFF").unwrap());
    assert!(dir.is_absolute() && dir.symlink_metadata().unwrap().is_dir());
    let path = dir.join(name);
    assert!(path.symlink_metadata().unwrap().is_file());
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .unwrap()
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() as u64 <= limit);
    bytes
}

fn fixtures() -> [Logical; 2] {
    let bytes = transfer("voter-catalog.ciphertext", 4096);
    let mut rest = bytes.as_slice();
    let mut next = || {
        let len = u16::from_be_bytes(rest.split_off(..2).unwrap().try_into().unwrap());
        assert!((1..=256).contains(&len));
        rest.split_off(..usize::from(len)).unwrap().to_vec()
    };
    let images = [true, false].map(|populated| {
        let mut keys = vec![keys::clock(), INDEX.to_vec()];
        if populated {
            let ns = NamespaceName::new("warehouse").unwrap();
            for name in ["orders", "returns"] {
                let owner = EntityPath::new(name).unwrap();
                let shadow = owner.dead_letter_queue().unwrap();
                keys.extend([
                    keys::entity_metadata(&ns, &owner),
                    keys::queue_config(&ns, &owner),
                    keys::queue_config(&ns, &shadow),
                    keys::queue_counters(&ns, if name == "orders" { &owner } else { &shadow }),
                ]);
            }
        }
        keys.sort();
        let meta = Rows::from([
            (FORMAT.to_vec(), PROFILE.to_vec()),
            (CONTROL.to_vec(), next()),
        ]);
        let records = keys.into_iter().map(|key| (key, next())).collect();
        Logical::from([("meta".into(), meta), ("records".into(), records)])
    });
    assert!(rest.is_empty());
    images
}

#[test]
#[ignore = "requires storage's emit_voter_catalog_ciphertext in a fresh private directory"]
fn inspect_seeded_voter_catalogs() {
    let [full, empty] = fixtures();
    let expected = Expected::new(1);
    let catalog = inspect_fixture(&full, &expected, true).unwrap();
    assert_eq!(catalog.clock(), Timestamp::from_millis(321));
    assert_eq!(catalog.queues().len(), 2);
    let orders = EntityPath::new("orders").unwrap();
    let returns = EntityPath::new("returns").unwrap();
    let first = &catalog.queues()[&orders];
    assert_eq!(first.counters, Some(QueueCounters::default()));
    assert_eq!(first.shadow_counters, None);
    let later = &catalog.queues()[&returns];
    assert_eq!(later.generation, 17);
    assert_eq!(later.counters, None);
    assert_eq!(later.shadow_counters, Some(QueueCounters::default()));
    assert!(
        check(&empty, &Expected::new(2))
            .unwrap()
            .queues()
            .is_empty()
    );

    for case in 0..9 {
        let mut wrong = Expected::new(1);
        match case {
            0 => wrong.local = 2,
            1 => wrong.local = 4,
            2 => wrong.identity = identity("different", "warehouse"),
            3 => wrong.identity = identity("catalog", "other"),
            4 => wrong.active = 1,
            5 => wrong.index = GroupIndexSecret::from_key_material(12, &[42; 32]).unwrap(),
            6 => wrong.index = GroupIndexSecret::from_key_material(11, &[41; 32]).unwrap(),
            7 => {
                wrong.keys.remove(&1);
            }
            _ => {
                wrong
                    .keys
                    .insert(2, WrappingKey::test_key(2, &[9; 32]).unwrap());
            }
        }
        assert!(check(&full, &wrong).is_err());
    }
    for case in 0..7 {
        let mut bad = full.clone();
        let meta = bad.get_mut("meta").unwrap();
        match case {
            0 => {
                meta.remove(FORMAT);
            }
            1 => {
                meta.remove(CONTROL);
            }
            2 => {
                meta.insert(b"extra".to_vec(), vec![1]);
            }
            3 => {
                meta.insert(FORMAT.to_vec(), 0x5359_4602_u32.to_be_bytes().to_vec());
            }
            4 => {
                meta.get_mut(CONTROL).unwrap().truncate(120);
                // One entry remains; its apparent tag comes from the second entry.
                let (result, requests) = run_fixture(&bad, &expected, false);
                assert!(matches!(result, Err(Error::Corrupt)));
                assert!(requests == [Request::Verify(1)]);
                continue;
            }
            5 => {
                meta.insert(CONTROL.to_vec(), empty["meta"][CONTROL].clone());
            }
            _ => {
                meta.insert(CONTROL.to_vec(), vec![0; 32 * 1024]);
            }
        }
        assert!(check(&bad, &expected).is_err());
    }
    let ns = expected.identity.namespace();
    let config = keys::queue_config(ns, &orders);
    let shadow = keys::queue_config(ns, &orders.dead_letter_queue().unwrap());
    for key in [
        keys::clock(),
        INDEX.to_vec(),
        keys::entity_metadata(ns, &orders),
        config.clone(),
        shadow.clone(),
    ] {
        let mut bad = full.clone();
        bad.get_mut("records").unwrap().remove(&key);
        assert!(check(&bad, &expected).is_err());
    }
    for case in 0..9 {
        let mut bad = full.clone();
        let rows = bad.get_mut("records").unwrap();
        let frame = rows[&config].clone();
        match case {
            0..=2 => {
                rows.insert(vec![0xf0 + case, 0, 1], frame);
            }
            3 => {
                rows.insert(vec![0xf3], frame);
            }
            4 => {
                rows.insert(vec![1; 4097], frame);
            }
            5 => {
                rows.insert(config.clone(), vec![1; 512]);
            }
            6 => {
                rows.insert(keys::clock(), empty["records"][&keys::clock()].clone());
            }
            7 => {
                rows.insert(INDEX.to_vec(), empty["records"][INDEX].clone());
            }
            _ => {
                let swapped = rows.insert(shadow.clone(), frame).unwrap();
                rows.insert(config.clone(), swapped);
            }
        }
        assert!(check(&bad, &expected).is_err());
    }
}
