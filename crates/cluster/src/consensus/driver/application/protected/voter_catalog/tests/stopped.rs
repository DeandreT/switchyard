use super::*;
use crate::{
    Journal,
    consensus::{ConsensusError, ConsensusStore, driver::application::composition::Hub},
};
use ::raft::eraftpb::{Entry, HardState};
use domain::{
    Command, CommandKind, DurableProposal, IndexedApplyOutcome, IndexedWriter, QueueConfig,
    QueueConfigUpdate,
};
use storage::{ConsensusMemoryStore, MemoryStore, StateStore};

thread_local! {
    static FINISHED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(in crate::consensus::driver::application::protected::voter_catalog) fn check_exclusion(
    path: &Path,
) {
    assert!(matches!(recover(path), Err(fjall::Error::Locked)));
    FINISHED.set(true);
}

fn run(
    image: &Logical,
    expected: &Expected,
    reaches_semantics: bool,
) -> Result<(), ApplicationError> {
    let dir = seed(image);
    let path = dir.path();
    let probe = Probe {
        compete: Some(path),
        expected,
        requests: RefCell::default(),
    };
    let reader = Stopped {
        expected: &expected.identity,
        local: expected.local,
        active: expected.active,
        operations: &probe,
        index: &expected.index,
        limits: ApplicationLimits::default(),
        retained: RetainedLogLimits::default(),
    };
    {
        let _lock = recover(path).unwrap();
        assert!(reader.accept(path).is_err());
        assert!(probe.requests.borrow().is_empty());
    }
    assert!(&snapshot(path) == image);
    FINISHED.set(false);
    let result = reader.accept(path);
    assert!(&snapshot(path) == image);
    assert_eq!(FINISHED.get(), reaches_semantics);
    if reaches_semantics {
        assert!(
            probe.requests.borrow().as_slice()
                == [Request::Verify(2), Request::Unwrap(1), Request::Unwrap(2)]
        );
    }
    result
}

#[test]
fn separated_log_sizes_are_checked_before_get() {
    for (key, length) in [
        (journal::metadata_key(journal::ROOT_TAG), 256),
        (journal::metadata_key(journal::FRONTIER_TAG), 256),
        (journal::entry_key(1), 1024 * 1024 + 512),
        (indexed::owner_key(), 256),
        (indexed::checkpoint_key(), 256),
        (raft::key(raft::ROOT), 4096),
        (raft::key(raft::HARD_STATE), 256),
        (raft::entry_key(1), 2 * 1024 * 1024 + 512),
        (vec![0xf2, 1], 128),
    ] {
        let meta = Rows::from([
            (FORMAT.to_vec(), PROFILE.to_vec()),
            (CONTROL.to_vec(), vec![0; 120]),
        ]);
        let records = Rows::from([(key, vec![0; length])]);
        let image = Logical::from([("meta".into(), meta), ("records".into(), records)]);
        let dir = seed_with_layout(&image, true);
        FETCHES.set(0);
        assert!(matches!(
            enumerate(dir.path(), Inspection::Stopped),
            Err(Error::Limit | Error::Address)
        ));
        assert_eq!(FETCHES.get(), 2);
        assert!(snapshot(dir.path()) == image);
    }
}

#[derive(Clone, Copy)]
enum Case {
    First,
    Second,
    Refusal,
    Pending,
}

fn proposal(name: &str, time: u64, kind: CommandKind) -> DurableProposal {
    DurableProposal::unbound(Command::new(
        NamespaceName::new("warehouse").unwrap(),
        EntityPath::new(name).unwrap(),
        Timestamp::from_millis(time),
        kind,
    ))
}

fn entry(index: u64, original: Option<&DurableProposal>) -> Entry {
    Entry {
        term: 2,
        index,
        context: vec![0xab, 0xcd].into(),
        data: original
            .map(|p| p.encode().unwrap())
            .unwrap_or_default()
            .into(),
        ..Default::default()
    }
}

// Independently establish every expected address and byte through the real
// writers. Neither the key schedule nor the proposal/digest comes from disk.
fn written(case: Case, expected: &Expected) -> Rows {
    let hub = Hub::new(
        Box::new(ConsensusMemoryStore::default()),
        ApplicationLimits::default(),
    );
    let mut store = ConsensusStore::bootstrap(
        hub.f2(),
        expected.identity.clone(),
        expected.local,
        RetainedLogLimits::default(),
    )
    .unwrap();
    let state = MemoryStore::default();
    let mut writer = IndexedWriter::open(state.clone()).unwrap();
    let mut journal = Journal::open(state.clone()).unwrap();
    let create = |name, at| {
        proposal(
            name,
            at,
            CommandKind::CreateQueue {
                config: Default::default(),
            },
        )
    };
    let a = create("a", 10);
    let b = create("b", 20);
    let update = proposal(
        "a",
        30,
        CommandKind::UpdateQueue {
            update: QueueConfigUpdate {
                max_delivery_count: Some(0),
                ..Default::default()
            },
        },
    );
    let (commit, applied, entries) = match case {
        Case::First | Case::Second => (0, 0, vec![]),
        Case::Refusal => (1, 1, vec![Some(&update)]),
        Case::Pending => {
            let mut log = vec![None; 67];
            log[1..5].copy_from_slice(&[Some(&a), Some(&b), Some(&update), Some(&update)]);
            log[66] = Some(&update);
            (5, 2, log)
        }
    };
    if !entries.is_empty() {
        let log: Vec<_> = entries
            .iter()
            .enumerate()
            .map(|(i, p)| entry(i as u64 + 1, *p))
            .collect();
        store
            .persist(
                &log,
                Some(&HardState {
                    term: 2,
                    vote: 1,
                    commit,
                    ..Default::default()
                }),
            )
            .unwrap();
        for (offset, p) in entries.iter().flatten().take(3).enumerate() {
            let i = offset as u64 + 1;
            journal.append(i, &p.encode().unwrap()).unwrap();
        }
        journal.commit(applied).unwrap();
        for (offset, p) in entries.iter().flatten().take(applied as usize).enumerate() {
            let result = writer.apply(offset as u64 + 1, p).unwrap();
            assert_eq!(
                matches!(result, IndexedApplyOutcome::Refused(_)),
                matches!(case, Case::Refusal)
            );
        }
    }
    let mut rows: Rows = state
        .snapshot()
        .unwrap()
        .into_entries()
        .into_iter()
        .collect();
    // The sealed profile always stores Clock, even on checkpoint-only refusal.
    rows.entry(keys::clock())
        .or_insert_with(|| codec::encode(&Timestamp::UNIX_EPOCH).unwrap());
    if matches!(case, Case::Pending) {
        // Additional explicit default counters on opposite endpoints; the
        // two corresponding absent rows must stay absent.
        for target in [
            EntityPath::new("a").unwrap(),
            EntityPath::new("b").unwrap().dead_letter_queue().unwrap(),
        ] {
            rows.insert(
                keys::queue_counters(expected.identity.namespace(), &target),
                codec::encode(&QueueCounters::default()).unwrap(),
            );
        }
    }
    rows.extend(hub.image().unwrap());
    rows
}

fn compare(image: &Logical, expected: &Expected, rows: &Rows) {
    let dir = seed(image);
    let (_db, image) = enumerate(dir.path(), Inspection::Stopped).unwrap();
    let group = expected.identity.fingerprint();
    let (catalog, logs) = image
        .authenticate(
            expected.identity.namespace(),
            group,
            scope_id(&group, expected.local),
            &FixtureKeyOperations(&expected.keys),
            expected.active,
            &expected.index,
        )
        .unwrap();
    assert_eq!(
        logical(&catalog, logs).unwrap(),
        rows.clone().into_iter().collect::<Vec<_>>()
    );
}

#[test]
#[ignore = "requires both storage ciphertext producers in one fresh private directory"]
fn accept_sealed_stopped_voters() {
    let first = Expected::new(1);
    let second = Expected::new(2);
    let [catalog, empty] = fixtures();
    assert!(run(&catalog, &first, false).is_err());
    assert!(run(&empty, &second, false).is_err());

    let bytes = transfer("stopped-voter.ciphertext", 32 * 1024);
    let mut rest = bytes.as_slice();
    let mut next = || {
        let len = u16::from_be_bytes(rest.split_off(..2).unwrap().try_into().unwrap());
        assert!((1..=512).contains(&len));
        rest.split_off(..usize::from(len)).unwrap().to_vec()
    };
    let [genesis, other, _, full] =
        [Case::First, Case::Second, Case::Refusal, Case::Pending].map(|case| {
            let expected = if matches!(case, Case::Second) {
                &second
            } else {
                &first
            };
            let rows = written(case, expected);
            let meta = Rows::from([
                (FORMAT.to_vec(), PROFILE.to_vec()),
                (CONTROL.to_vec(), next()),
            ]);
            let records: Rows = rows
                .keys()
                .cloned()
                .chain([INDEX.to_vec()])
                .map(|key| (key, next()))
                .collect();
            let image = Logical::from([("meta".into(), meta), ("records".into(), records)]);
            compare(&image, expected, &rows);
            run(&image, expected, true).unwrap();
            image
        });
    for (i, key) in [
        journal::entry_key(3),
        indexed::checkpoint_key(),
        raft::key(raft::ROOT),
        raft::entry_key(67),
    ]
    .into_iter()
    .enumerate()
    {
        let mut bad = full.clone();
        bad.get_mut("records").unwrap().insert(key.clone(), next());
        if i == 3 {
            let session = proposal(
                "c",
                40,
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        requires_session: true,
                        ..Default::default()
                    },
                },
            );
            let mut rows = written(Case::Pending, &first);
            rows.insert(key, raft::encode_entry(&entry(67, Some(&session))).unwrap());
            compare(&bad, &first, &rows);
        }
        let error = run(&bad, &first, true).unwrap_err();
        match i {
            0 => assert!(matches!(
                error,
                ApplicationError::Corrupt("F0 differs from committed F2 original")
            )),
            1 => assert!(matches!(
                error,
                ApplicationError::Indexed(domain::IndexedApplyError::ConflictingProposal {
                    index: 2
                })
            )),
            2 => assert!(matches!(
                error,
                ApplicationError::Consensus(ConsensusError::ForeignIdentity)
            )),
            _ => assert!(matches!(error, ApplicationError::InvalidProposal)),
        }
    }
    assert!(rest.is_empty());
    let mut controls = genesis.clone();
    controls
        .get_mut("records")
        .unwrap()
        .retain(|key, _| key[0] != 0xf2);
    assert!(run(&controls, &first, false).is_err());
    for key in [raft::key(raft::ROOT), raft::key(raft::HARD_STATE)] {
        let mut bad = genesis.clone();
        bad.get_mut("records").unwrap().remove(&key);
        assert!(run(&bad, &first, false).is_err());
    }
    for (source, target) in [
        (journal::entry_key(1), journal::entry_key(2)),
        (raft::entry_key(2), raft::entry_key(3)),
    ] {
        let mut bad = full.clone();
        bad.get_mut("records")
            .unwrap()
            .insert(target, full["records"][&source].clone());
        assert!(run(&bad, &first, false).is_err());
    }
    for (space, key) in [
        ("meta", CONTROL),
        ("records", INDEX),
        ("records", keys::clock().as_slice()),
    ] {
        let mut bad = genesis.clone();
        bad.get_mut(space)
            .unwrap()
            .insert(key.to_vec(), other[space][key].clone());
        assert!(run(&bad, &first, false).is_err());
    }
    for key in [
        journal::entry_key(2),
        indexed::owner_key(),
        indexed::checkpoint_key(),
        raft::entry_key(66),
    ] {
        let mut bad = full.clone();
        bad.get_mut("records").unwrap().remove(&key);
        assert!(run(&bad, &first, true).is_err());
        let mut bad = full.clone();
        *bad.get_mut("records")
            .unwrap()
            .get_mut(&key)
            .unwrap()
            .last_mut()
            .unwrap() ^= 1;
        assert!(run(&bad, &first, false).is_err());
    }
    for case in 0..7 {
        let mut wrong = Expected::new(1);
        match case {
            0 => wrong.local = 2,
            1 => wrong.local = 4,
            2 => wrong.identity = identity("different", "warehouse"),
            3 => wrong.identity = identity("catalog", "other"),
            4 => wrong.active = 1,
            5 => wrong.index = GroupIndexSecret::from_key_material(11, &[41; 32]).unwrap(),
            _ => {
                wrong.keys.remove(&1);
            }
        }
        assert!(run(&full, &wrong, false).is_err());
    }
}
