use super::super::genesis::{Failure, create};
use super::*;
use std::{cell::Cell, fs, path::PathBuf};

thread_local! {
    static LOSE_SECOND_ACK: Cell<bool> = const { Cell::new(false) };
    static COMMITS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

pub(in crate::consensus::driver::application::protected::voter_catalog) fn acknowledge<'a>(
    local: u64,
    paths: impl Iterator<Item = &'a Path>,
) -> fjall::Result<()> {
    COMMITS.with_borrow_mut(|ids| ids.push(local));
    for path in paths {
        assert!(matches!(recover(path), Err(fjall::Error::Locked)));
    }
    if local == 2 && LOSE_SECOND_ACK.replace(false) {
        return Err(std::io::Error::other("lost acknowledgement").into());
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    Wrap,
    Sign,
    Verify,
}

struct Provider {
    expected: Expected,
    paths: [PathBuf; 3],
    fault: Fault,
    wrapped: RefCell<Vec<u64>>,
    checked: RefCell<Vec<u64>>,
}

impl Provider {
    fn new(root: &Path, fault: Fault) -> Self {
        COMMITS.with_borrow_mut(Vec::clear);
        Self {
            expected: Expected::new(1),
            paths: [1, 2, 3].map(|id| root.join(format!("voter-{id}"))),
            fault,
            wrapped: RefCell::default(),
            checked: RefCell::default(),
        }
    }

    fn run(&self, root: &Path) -> Result<(), Failure> {
        create(
            root,
            &self.expected.identity,
            self,
            self.expected.active,
            &self.expected.index,
        )
    }

    fn voter(&self, id: &[u8; 32], profile: u32) -> u64 {
        assert_eq!(profile.to_be_bytes(), PROFILE);
        for path in &self.paths {
            assert!(matches!(recover(path), Err(fjall::Error::Locked)));
        }
        let group = self.expected.identity.fingerprint();
        (1..=3)
            .find(|local| &scope_id(&group, *local) == id)
            .unwrap()
    }
}

impl WrappingOperations for Provider {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        let local = self.voter(context.store_id(), context.profile());
        self.wrapped.borrow_mut().push(local);
        if local == 3 && self.fault == Fault::Wrap {
            return Err(WrappingFailure::Unavailable);
        }
        FixtureKeyOperations(&self.expected.keys).wrap(context, key)
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        out: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        let local = self.voter(context.store_id(), context.profile());
        self.checked.borrow_mut().push(local);
        FixtureKeyOperations(&self.expected.keys).unwrap(context, wrapped, out)
    }
}

impl RotationOperations for Provider {
    fn sign_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
    ) -> Result<RotationTag, WrappingFailure> {
        let local = self.voter(context.store_id(), context.profile());
        if local == 3 && self.fault == Fault::Sign {
            return Err(WrappingFailure::Unavailable);
        }
        FixtureKeyOperations(&self.expected.keys).sign_rotation(context, bytes)
    }

    fn verify_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
        tag: &RotationTag,
    ) -> Result<(), WrappingFailure> {
        let local = self.voter(context.store_id(), context.profile());
        if local == 3 && self.fault == Fault::Verify {
            return Err(WrappingFailure::Integrity);
        }
        FixtureKeyOperations(&self.expected.keys).verify_rotation(context, bytes, tag)
    }
}

fn empty() -> Logical {
    Logical::from([
        ("meta".into(), Rows::new()),
        ("records".into(), Rows::new()),
    ])
}

fn inspect_genesis(path: &Path, expected: &Expected, local: u64) {
    let before = snapshot(path);
    assert_eq!(before.len(), 2);
    let meta = &before["meta"];
    assert_eq!(meta.len(), 2);
    assert_eq!(meta[FORMAT], PROFILE);
    assert_eq!(meta[CONTROL].len(), 40 + 48 + 32);
    assert_eq!(&meta[CONTROL][..8], &expected.active.to_be_bytes());
    let records = &before["records"];
    assert_eq!(records.len(), 4);
    for frame in records.values() {
        assert_eq!(&frame[1..41], &meta[CONTROL][..40]);
    }
    assert_eq!(records[INDEX].len(), 73 + 8 + 32);
    let probe = Probe {
        compete: Some(path),
        expected,
        requests: RefCell::default(),
    };
    let reader = Stopped {
        expected: &expected.identity,
        local,
        operations: &probe,
        active: expected.active,
        index: &expected.index,
        limits: ApplicationLimits::default(),
        retained: RetainedLogLimits::default(),
    };
    reader.accept(path).unwrap();
    assert!(probe.requests.borrow().as_slice() == [Request::Verify(2), Request::Unwrap(2)]);
    for bad in [
        GroupIndexSecret::from_key_material(12, &[42; 32]).unwrap(),
        GroupIndexSecret::from_key_material(11, &[43; 32]).unwrap(),
    ] {
        assert!(
            Stopped {
                index: &bad,
                ..reader
            }
            .accept(path)
            .is_err()
        );
    }
    assert!(
        Stopped {
            local: local % 3 + 1,
            ..reader
        }
        .accept(path)
        .is_err()
    );
    {
        let (_db, image) = enumerate(path, Inspection::Stopped).unwrap();
        let group = expected.identity.fingerprint();
        let (catalog, logs) = image
            .authenticate(
                expected.identity.namespace(),
                group,
                scope_id(&group, local),
                &probe,
                expected.active,
                &expected.index,
            )
            .unwrap();
        let replica = expected.identity.replica_bytes(local).unwrap();
        let rows = logical(&catalog, logs).unwrap();
        assert_eq!(
            rows,
            [
                (
                    keys::clock(),
                    codec::encode(&Timestamp::UNIX_EPOCH).unwrap()
                ),
                (raft::key(raft::ROOT), raft::encode_root(&replica).unwrap()),
                (
                    raft::key(raft::HARD_STATE),
                    raft::encode_hard_state(&Default::default()).unwrap()
                ),
            ]
        );
    }
    assert!(snapshot(path) == before);
}

#[test]
fn three_voters_publish_once_and_pass_stopped_inspection() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Provider::new(&root, Fault::None);
    provider.run(&root).unwrap();
    assert_eq!(*provider.checked.borrow(), [1, 2, 3, 1, 2, 3]);
    let before = provider.paths.each_ref().map(|p| snapshot(p));
    for (i, path) in provider.paths.iter().enumerate() {
        inspect_genesis(path, &provider.expected, i as u64 + 1);
    }
    assert_eq!(provider.run(&root), Err(Failure::Refused));
    assert_eq!(*provider.wrapped.borrow(), [1, 2, 3]);
    COMMITS.with_borrow(|ids| assert_eq!(ids.as_slice(), [1, 2, 3]));
    assert!(provider.paths.each_ref().map(|p| snapshot(p)) == before);
}

#[test]
fn concurrent_creators_have_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let start = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let workers = [(); 2].map(|()| {
            scope.spawn(|| {
                let provider = Provider::new(&root, Fault::None);
                start.wait();
                let result = provider.run(&root);
                if result.is_err() {
                    assert!(provider.wrapped.borrow().is_empty());
                }
                result
            })
        });
        workers.map(|worker| worker.join().unwrap())
    });
    assert!(matches!(
        results,
        [Ok(()), Err(Failure::Refused)] | [Err(Failure::Refused), Ok(())]
    ));
    let provider = Provider::new(&root, Fault::None);
    for (i, path) in provider.paths.iter().enumerate() {
        inspect_genesis(path, &provider.expected, i as u64 + 1);
    }
}

#[test]
fn last_refusal_leaves_only_unusable_empty_structure() {
    for fault in [Fault::Wrap, Fault::Sign, Fault::Verify] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let provider = Provider::new(&root, fault);
        assert_eq!(provider.run(&root), Err(Failure::Refused));
        assert_eq!(*provider.checked.borrow(), [1, 2]);
        assert_eq!(provider.run(&root), Err(Failure::Refused));
        assert_eq!(*provider.wrapped.borrow(), [1, 2, 3]);
        COMMITS.with_borrow(|ids| assert!(ids.is_empty()));
        for path in &provider.paths {
            assert!(snapshot(path) == empty());
        }
    }
}

#[test]
fn lost_second_ack_stops_without_rollback_or_retry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Provider::new(&root, Fault::None);
    LOSE_SECOND_ACK.set(true);
    assert_eq!(provider.run(&root), Err(Failure::Uncertain(2)));
    assert_eq!(*provider.checked.borrow(), [1, 2, 3]);
    let before = provider.paths.each_ref().map(|p| snapshot(p));
    inspect_genesis(&provider.paths[0], &provider.expected, 1);
    inspect_genesis(&provider.paths[1], &provider.expected, 2);
    assert!(before[2] == empty());
    assert_eq!(provider.run(&root), Err(Failure::Refused));
    COMMITS.with_borrow(|ids| assert_eq!(ids.as_slice(), [1, 2]));
    assert!(provider.paths.each_ref().map(|p| snapshot(p)) == before);
}

#[test]
fn existing_last_destination_is_never_adopted_or_modified() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Provider::new(&root, Fault::None);
    let [first, second, third] = &provider.paths;
    fs::create_dir(third).unwrap();
    assert_eq!(provider.run(&root), Err(Failure::Refused));
    assert_eq!(fs::read_dir(third).unwrap().count(), 0);
    {
        let db = Database::builder(third).open().unwrap();
        let meta = db.keyspace("meta", KeyspaceCreateOptions::default).unwrap();
        meta.insert(FORMAT, b"foreign").unwrap();
        db.keyspace("records", KeyspaceCreateOptions::default)
            .unwrap()
            .insert(INDEX, b"interrupted")
            .unwrap();
        db.persist(fjall::PersistMode::SyncAll).unwrap();
        assert_eq!(provider.run(&root), Err(Failure::Refused));
    }
    let before = snapshot(third);
    assert_eq!(provider.run(&root), Err(Failure::Refused));
    assert!(snapshot(third) == before);
    assert!(!first.exists() && !second.exists());
    assert!(provider.wrapped.borrow().is_empty());
}

#[cfg(unix)]
#[test]
fn aliases_and_dangling_destinations_are_not_fresh() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let provider = Provider::new(&root, Fault::None);
    let alias = root.join("alias");
    symlink(&root, &alias).unwrap();
    assert_eq!(provider.run(&alias), Err(Failure::Refused));
    symlink(&provider.paths[0], &provider.paths[2]).unwrap();
    assert_eq!(provider.run(&root), Err(Failure::Refused));
    assert!(!provider.paths[0].exists());
    assert!(provider.paths[2].is_symlink());
}
