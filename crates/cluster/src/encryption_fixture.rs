//! Non-serving witnesses using real codecs and atomic persistence.
//! Neither adapter is compiled into a serving build or exposed to the driver.

use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicU8, Ordering},
};

use domain::{
    BoundCommand, Command, CommandKind, DurableProposal, EntityPath, IndexedWriter, NamespaceName,
    QueueConfig, StateMachine, Timestamp, keys,
};
use storage::{
    ConsensusBackend, ConsensusMemoryStore, Key, MemoryStore, Mutation, StateStore, StorageError,
    StoreSnapshot, Value, WriteBatch,
    encryption::{Entity, EntityKind, Error, FixtureStore, Record, Scope, WrappingKey},
};

use crate::{
    CommittedReplay, Journal,
    consensus::{
        ConsensusIdentity, ConsensusStore, RetainedLogLimits, Voter,
        raft::eraftpb::{Entry, HardState},
    },
    journal,
};

const NS: &str = "fixture";
const QUEUE: &str = "orders";
const DLQ: &str = "orders/$deadletterqueue";
const F0: &[u8] = b"\xF0switchyard/journal\0";
const F1: &[u8] = b"\xF1switchyard/replay\0";
const F2: &[u8] = b"\xF2switchyard/consensus\0";
const PAYLOAD: &[u8] = b"isolated fixture message body";
const CONTEXT: &[u8] = b"isolated fixture independent consensus context";

fn namespace() -> NamespaceName {
    NamespaceName::new(NS).unwrap()
}

fn queue() -> EntityPath {
    EntityPath::new(QUEUE).unwrap()
}

fn address(key: &[u8]) -> Result<Record<'static>, Error> {
    if key == keys::clock() {
        return Ok(Record::Clock);
    }
    if let Some(suffix) = key.strip_prefix(F0) {
        return match suffix {
            [0 | 1] => Ok(Record::Journal),
            [2, ordinal @ ..] if ordinal.len() == 8 => Ok(Record::Journal),
            // A retained anchor is expressly unsupported.
            _ => Err(Error::Address),
        };
    }
    if let Some(suffix) = key.strip_prefix(F1) {
        return match suffix {
            [0 | 1] => Ok(Record::Checkpoint),
            _ => Err(Error::Address),
        };
    }
    if let Some(suffix) = key.strip_prefix(F2) {
        return match suffix {
            [0 | 1] => Ok(Record::Consensus),
            [2, index @ ..] if index.len() == 8 => Ok(Record::Consensus),
            _ => Err(Error::Address),
        };
    }
    if !matches!(key.first(), Some(0x01..=0x0D | 0x11)) {
        return Err(Error::Address);
    }
    let (namespace, path) = keys::entity_scope_parts(key).ok_or(Error::Address)?;
    if namespace != NS {
        return Err(Error::Address);
    }
    if key == keys::entity_metadata(&self::namespace(), &queue()) {
        return Ok(Record::Owner);
    }
    let target = match path {
        QUEUE => QUEUE,
        DLQ => DLQ,
        _ => return Err(Error::Address),
    };
    Ok(Record::Entity(Entity {
        target,
        owner: QUEUE,
        kind: EntityKind::Queue,
        // This fixture is pinned independently to a single fresh generation.
        generation: 1,
    }))
}

fn original(bytes: &[u8]) -> Result<DurableProposal, Error> {
    let proposal = DurableProposal::decode(bytes).map_err(|_| Error::Corrupt)?;
    let command = proposal.command();
    if command.namespace.as_str() != NS || command.entity.as_str() != QUEUE {
        return Err(Error::Address);
    }
    Ok(proposal)
}

fn validate_log(key: &[u8], value: &[u8]) -> Result<(), Error> {
    if let Some(suffix) = key.strip_prefix(F0) {
        match suffix {
            [0] if value != 1u32.to_be_bytes() => return Err(Error::Corrupt),
            [2, ..] => {
                let entry = journal::decode_entry(key, value).map_err(|_| Error::Corrupt)?;
                original(entry.payload())?;
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Clone)]
struct LocalFixture {
    store: Arc<Mutex<FixtureStore>>,
    fault: Arc<AtomicU8>,
}

impl LocalFixture {
    fn new(store: FixtureStore) -> Self {
        Self {
            store: Arc::new(Mutex::new(store)),
            fault: Arc::new(AtomicU8::new(0)),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, FixtureStore>, StorageError> {
        self.store.lock().map_err(|_| StorageError::LockPoisoned)
    }

    fn ciphertext(&self, key: &[u8]) -> Option<Value> {
        self.lock().unwrap().ciphertext(key).unwrap()
    }

    fn append(&self, index: u64, bytes: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
        original(bytes)?;
        Journal::open(self.clone())?.append(index, bytes)?;
        Ok(())
    }

    fn verify_originals(&self) -> Result<(), StorageError> {
        let mut start = F0.to_vec();
        loop {
            let page = self.scan_from(F0, &start, 32)?;
            let Some((key, _)) = page.last() else {
                return Ok(());
            };
            start.clone_from(key);
            start.push(0);
        }
    }
}

fn storage_error(error: Error) -> StorageError {
    StorageError::Backend {
        operation: "access protected fixture",
        detail: error.to_string(),
    }
}

impl StateStore for LocalFixture {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        let store = self.lock()?;
        let value = match address(key) {
            Ok(record) => store.read(record, key).map_err(storage_error)?,
            Err(error) => {
                // Ordinary domain preflights also probe absent unsupported
                // families (e.g. capacity usage). No existing row is ignored.
                if store.ciphertext(key).map_err(storage_error)?.is_some() {
                    return Err(storage_error(error));
                }
                None
            }
        };
        if let Some(value) = &value {
            validate_log(key, value).map_err(storage_error)?;
        }
        Ok(value)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        let rows = self
            .lock()?
            .scan(prefix, start, limit, address)
            .map_err(storage_error)?;
        for (key, value) in &rows {
            validate_log(key, value).map_err(storage_error)?;
        }
        Ok(rows)
    }

    fn apply(&self, mut batch: WriteBatch) -> Result<(), StorageError> {
        for mutation in batch.mutations() {
            if let Mutation::Put { key, value } = mutation {
                validate_log(key, value).map_err(storage_error)?;
            }
        }
        let fault = self.fault.swap(0, Ordering::SeqCst);
        if fault == 1 {
            // Force a late address rejection after sealer allocations, before
            // the physical batch is handed to Memory/Fjall.
            batch.push_put(vec![0xFF], Vec::new());
        }
        self.lock()?.apply(batch, address).map_err(storage_error)?;
        if fault == 2 {
            return Err(storage_error(Error::Retired));
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(storage_error(Error::Address))
    }
}

struct LocalConsensus(LocalFixture);

impl ConsensusBackend for LocalConsensus {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        assert!(key.starts_with(F2));
        self.0.get(key)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        assert!(prefix.is_empty() || prefix.starts_with(F2));
        self.0
            .scan_from(if prefix.is_empty() { F2 } else { prefix }, start, limit)
    }

    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        assert!(batch.mutations().iter().all(|mutation| match mutation {
            Mutation::Put { key, .. } | Mutation::Delete { key } => key.starts_with(F2),
        }));
        self.0.apply(batch)
    }
}

fn identity() -> ConsensusIdentity {
    let voters = std::array::from_fn(|index| Voter {
        id: (index + 1) as u64,
        endpoint: ([127, 0, 0, 1], 14001 + index as u16).into(),
    });
    ConsensusIdentity::new("local".into(), "fixture".into(), namespace(), voters).unwrap()
}

fn scope() -> Scope {
    Scope::new(NS.into(), identity().fingerprint()).unwrap()
}

fn command(ns: NamespaceName, at: u64, kind: CommandKind) -> Command {
    Command::new(ns, queue(), Timestamp::from_millis(at), kind)
}

fn create(ns: NamespaceName) -> DurableProposal {
    DurableProposal::unbound(command(
        ns,
        10,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    ))
}

fn send(control: &MemoryStore) -> DurableProposal {
    let binding = StateMachine::new(control.clone())
        .bind_entity(&namespace(), &queue())
        .unwrap();
    assert_eq!(binding.generation(), 1);
    DurableProposal::bound(BoundCommand::new(
        binding,
        command(
            namespace(),
            20,
            CommandKind::Send {
                message_id: "fixture-id".into(),
                body: PAYLOAD.to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        ),
    ))
    .unwrap()
}

fn log_entry(index: u64, bytes: Vec<u8>) -> Entry {
    let mut entry = Entry::default();
    entry.set_index(index);
    entry.set_term(1);
    entry.set_data(bytes.into());
    entry.set_context(CONTEXT.to_vec().into());
    entry
}

fn hard_state(index: u64) -> HardState {
    let mut state = HardState::default();
    state.set_term(1);
    state.set_commit(index);
    state
}

fn verify_reopen(fixture: &LocalFixture) -> CommittedReplay<LocalFixture> {
    fixture.verify_originals().unwrap();
    let replay = CommittedReplay::open(fixture.clone()).unwrap();
    if replay.applied_index().unwrap() != 0 {
        let binding = StateMachine::new(fixture.clone())
            .bind_entity(&namespace(), &queue())
            .unwrap();
        assert_eq!(binding.owner(), &queue());
        assert_eq!(binding.kind(), domain::EntityBindingKind::Queue);
        assert_eq!(binding.generation(), 1);
    }
    replay
}

#[test]
fn memory_and_fjall_preserve_f2_f0_original_and_f1_atomic_effects() {
    for durable in [false, true] {
        for fault in [0, 1, 2] {
            verify_pipeline(durable, fault);
        }
    }
}

fn verify_pipeline(durable: bool, fault: u8) {
    let directory = tempfile::tempdir().unwrap();
    let key = WrappingKey::generate(1).unwrap();
    let fixture = LocalFixture::new(if durable {
        FixtureStore::create_fjall(directory.path(), scope(), &key).unwrap()
    } else {
        FixtureStore::memory(scope(), &key).unwrap()
    });
    let plain = MemoryStore::default();
    let mut expected = IndexedWriter::open(plain.clone()).unwrap();
    let create = create(namespace());
    expected.apply(1, &create).unwrap();
    let send = send(&plain);
    let originals = [
        log_entry(1, create.encode().unwrap()),
        log_entry(2, send.encode().unwrap()),
    ];

    let mut local = ConsensusStore::bootstrap(
        LocalConsensus(fixture.clone()),
        identity(),
        1,
        RetainedLogLimits::default(),
    )
    .unwrap();
    // Entry 2 (with both payload and context) is first durable but uncommitted.
    local.persist(&originals, Some(&hard_state(1))).unwrap();
    let retained = local.read_entries(1, 2).unwrap();
    assert_eq!(retained, originals);
    let mut f2_entry = F2.to_vec();
    f2_entry.push(2);
    f2_entry.extend_from_slice(&2u64.to_be_bytes());
    let f2_ciphertext = fixture.ciphertext(&f2_entry).unwrap();
    for secret in [PAYLOAD, CONTEXT] {
        assert!(
            !f2_ciphertext
                .windows(secret.len())
                .any(|window| window == secret)
        );
    }
    local.persist(&[], Some(&hard_state(2))).unwrap();
    assert_eq!(local.application_ordinal(2).unwrap(), Some(2));
    drop(local);
    for source in retained {
        fixture.append(source.index, &source.data).unwrap();
    }
    let mut journal = Journal::open(fixture.clone()).unwrap();
    journal.commit(2).unwrap();
    assert_eq!(
        journal.read_committed(2, 1).unwrap()[0].payload(),
        &originals[1].data[..]
    );
    drop(journal);
    let f0_ciphertext = fixture.ciphertext(&journal::entry_key(2)).unwrap();
    assert!(
        !f0_ciphertext
            .windows(PAYLOAD.len())
            .any(|window| window == PAYLOAD)
    );
    let mut replay = verify_reopen(&fixture);
    assert_eq!(replay.replay_batch(1).unwrap().applied_index, 1);
    let baseline: Vec<_> = plain
        .snapshot()
        .unwrap()
        .entries()
        .iter()
        .map(|(key, _)| (key.clone(), fixture.ciphertext(key).unwrap()))
        .collect();

    fixture.fault.store(fault, Ordering::SeqCst);
    if fault == 0 {
        assert_eq!(replay.replay_batch(1).unwrap().applied_index, 2);
    } else {
        assert!(replay.replay_batch(1).is_err());
        assert!(replay.replay_batch(1).is_err());
    }
    drop(replay);
    let expect_applied = if fault == 1 { 1 } else { 2 };
    let fixture = if durable {
        drop(fixture);
        LocalFixture::new(
            FixtureStore::recover_fjall(directory.path(), scope(), Some(&key), address).unwrap(),
        )
    } else {
        fixture
    };
    let local = ConsensusStore::open(
        LocalConsensus(fixture.clone()),
        identity(),
        1,
        RetainedLogLimits::default(),
    )
    .unwrap();
    assert_eq!(local.read_entries(1, 2).unwrap(), originals);
    assert_eq!(local.application_ordinal(2).unwrap(), Some(2));
    drop(local);
    let mut replay = verify_reopen(&fixture);
    assert_eq!(replay.applied_index().unwrap(), expect_applied);
    if fault == 1 {
        for (key, sealed) in &baseline {
            assert_eq!(fixture.ciphertext(key).as_ref(), Some(sealed));
        }
        assert_eq!(fixture.scan_from(&[3], &[3], 1).unwrap(), vec![]);
    } else {
        expected.apply(2, &send).unwrap();
    }
    assert_domain(&fixture, &plain);

    if fault == 1 {
        if durable {
            fixture.lock().unwrap().start_epoch(&key).unwrap();
        }
        assert_eq!(replay.replay_batch(1).unwrap().applied_index, 2);
        expected.apply(2, &send).unwrap();
        assert_domain(&fixture, &plain);
    }
    assert_eq!(
        replay.latest_applied_digest().unwrap(),
        expected.latest_applied_digest().unwrap()
    );
    assert_eq!(
        fixture.ciphertext(&journal::entry_key(2)).unwrap(),
        f0_ciphertext
    );
    assert_eq!(fixture.ciphertext(&f2_entry).unwrap(), f2_ciphertext);
    let limits = crate::SnapshotLimits {
        max_encoded_bytes: 32 * 1024 * 1024,
        max_records: 4096,
        max_key_bytes: 4096,
        max_value_bytes: 4 * 1024 * 1024,
    };
    assert!(crate::SnapshotCapture::logical(&fixture, limits).is_err());
}

fn assert_domain(fixture: &LocalFixture, plain: &MemoryStore) {
    let all = fixture.scan_from(b"", b"", 4096).unwrap();
    let domain_and_checkpoint: Vec<_> = all
        .into_iter()
        .filter(|(key, _)| !key.starts_with(F0) && !key.starts_with(F2))
        .collect();
    assert_eq!(domain_and_checkpoint, plain.snapshot().unwrap().entries());
    for (key, value) in domain_and_checkpoint {
        let sealed = fixture.ciphertext(&key).unwrap();
        assert_eq!(sealed.len(), value.len() + 73);
        assert!(
            !sealed
                .windows(PAYLOAD.len())
                .any(|window| window == PAYLOAD)
        );
    }
}

#[test]
fn foreign_or_opaque_originals_and_anchors_refuse_before_effects() {
    let key = WrappingKey::generate(1).unwrap();
    let fixture = LocalFixture::new(FixtureStore::memory(scope(), &key).unwrap());
    let foreign = create(NamespaceName::new("neighbor").unwrap())
        .encode()
        .unwrap();
    assert!(fixture.append(1, &foreign).is_err());
    // Even the ordinary opaque API cannot persist invalid data through this adapter.
    assert!(
        Journal::open(fixture.clone())
            .unwrap()
            .append(1, b"opaque")
            .is_err()
    );
    assert!(
        fixture
            .apply(WriteBatch::default().put(journal::anchor_key(), Vec::new()))
            .is_err()
    );
    assert!(fixture.scan_from(b"", b"", 16).unwrap().is_empty());

    // Test-only lower-layer setup of a valid AEAD image containing the wrong
    // logical original. Matching ciphertext scope is not namespace admission.
    let plain = MemoryStore::default();
    let mut legacy = Journal::open(plain.clone()).unwrap();
    legacy.append(1, &foreign).unwrap();
    legacy.commit(1).unwrap();
    let batch = plain
        .snapshot()
        .unwrap()
        .entries()
        .iter()
        .fold(WriteBatch::default(), |batch, (key, value)| {
            batch.put(key.clone(), value.clone())
        });
    fixture.lock().unwrap().apply(batch, address).unwrap();
    let before = fixture.ciphertext(&journal::entry_key(1));
    assert!(CommittedReplay::open(fixture.clone()).is_err());
    assert_eq!(fixture.ciphertext(&journal::entry_key(1)), before);
    assert_eq!(fixture.ciphertext(&keys::clock()), None);
    assert!(fixture.scan_from(F1, F1, 2).unwrap().is_empty());
}

fn verify_restored_image(view: &FixtureStore) -> Result<(), Error> {
    // Run the existing logical owners against private volatile views before
    // any native restore writes.
    let journal = MemoryStore::default();
    let mut local = ConsensusMemoryStore::default();
    let mut replay_rows = WriteBatch::default();
    let mut consensus_rows = WriteBatch::default();
    for (key, value) in view.scan(b"", b"", 4096, address)? {
        validate_log(&key, &value)?;
        if key.starts_with(F2) {
            consensus_rows.push_put(key, value);
        } else {
            replay_rows.push_put(key, value);
        }
    }
    journal.apply(replay_rows)?;
    local.apply(consensus_rows)?;
    CommittedReplay::open(journal).map_err(|_| Error::Corrupt)?;
    ConsensusStore::open(local, identity(), 1, RetainedLogLimits::default())
        .map_err(|_| Error::Corrupt)?;
    Ok(())
}

#[test]
fn rotating_fjall_restore_preserves_f2_f0_and_pending_replay_identity() {
    use std::collections::BTreeMap;

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let target = root.path().join("restored");
    let keys = BTreeMap::from([
        (1, WrappingKey::generate(1).unwrap()),
        (2, WrappingKey::generate(2).unwrap()),
    ]);
    let fixture =
        LocalFixture::new(FixtureStore::create_rotating_fjall(&source, scope(), &keys, 1).unwrap());
    let plain = MemoryStore::default();
    let mut expected = IndexedWriter::open(plain.clone()).unwrap();
    let create = create(namespace());
    expected.apply(1, &create).unwrap();
    let send = send(&plain);
    let entries = [
        log_entry(1, create.encode().unwrap()),
        log_entry(2, send.encode().unwrap()),
    ];
    let mut local = ConsensusStore::bootstrap(
        LocalConsensus(fixture.clone()),
        identity(),
        1,
        RetainedLogLimits::default(),
    )
    .unwrap();
    local.persist(&entries, Some(&hard_state(2))).unwrap();
    drop(local);
    for entry in &entries {
        fixture.append(entry.index, &entry.data).unwrap();
    }
    Journal::open(fixture.clone()).unwrap().commit(2).unwrap();
    let mut replay = verify_reopen(&fixture);
    assert_eq!(replay.replay_batch(1).unwrap().applied_index, 1);
    let digest = replay.latest_applied_digest().unwrap();
    drop(replay);
    let before = fixture.scan_from(b"", b"", 4096).unwrap();
    let image = {
        let mut view = fixture.lock().unwrap();
        view.rotate_to(&keys, 2).unwrap();
        for prefix in [F0, F1, F2] {
            let first = view.scan_keys(prefix, 4).unwrap();
            let old = view.ciphertext(first.last().unwrap()).unwrap().unwrap();
            assert_eq!(&old[1..9], &1u64.to_be_bytes());
            view.rewrite_page(prefix, address).unwrap();
            for key in first {
                assert_eq!(
                    &view.ciphertext(&key).unwrap().unwrap()[1..9],
                    &2u64.to_be_bytes()
                );
            }
        }
        assert_eq!(
            &view.ciphertext(&keys::clock()).unwrap().unwrap()[1..9],
            &1u64.to_be_bytes()
        );
        view.capture_protected_image(&keys).unwrap()
    };
    assert_eq!(fixture.scan_from(b"", b"", 4096).unwrap(), before);
    let incompatible = MemoryStore::default();
    let mut log = Journal::open(incompatible.clone()).unwrap();
    let foreign = self::create(NamespaceName::new("neighbor").unwrap())
        .encode()
        .unwrap();
    log.append(1, &foreign).unwrap();
    let wrong = incompatible.get(&journal::entry_key(1)).unwrap().unwrap();
    let invalid = {
        let mut view = fixture.lock().unwrap();
        view.apply(
            WriteBatch::default().put(journal::entry_key(1), wrong),
            address,
        )
        .unwrap();
        view.capture_protected_image(&keys).unwrap()
    };
    assert!(matches!(
        FixtureStore::restore_rotating_fjall(
            &target,
            scope(),
            &keys,
            &invalid,
            address,
            verify_restored_image,
        ),
        Err(Error::Address)
    ));
    assert!(!target.exists());
    drop(fixture);

    let restored = LocalFixture::new(
        FixtureStore::restore_rotating_fjall(
            &target,
            scope(),
            &keys,
            &image,
            address,
            verify_restored_image,
        )
        .unwrap(),
    );
    let local = ConsensusStore::open(
        LocalConsensus(restored.clone()),
        identity(),
        1,
        RetainedLogLimits::default(),
    )
    .unwrap();
    assert_eq!(local.read_entries(1, 2).unwrap(), entries);
    assert_eq!(local.hard_state().unwrap(), &hard_state(2));
    assert_eq!(local.application_ordinal(2).unwrap(), Some(2));
    drop(local);
    let mut replay = verify_reopen(&restored);
    assert_eq!(replay.applied_index().unwrap(), 1);
    assert_eq!(replay.committed_index().unwrap(), 2);
    assert_eq!(replay.latest_applied_digest().unwrap(), digest);
    assert_eq!(restored.scan_from(b"", b"", 4096).unwrap(), before);
    restored.lock().unwrap().activate_rotation(&keys).unwrap();
    assert_eq!(replay.replay_batch(1).unwrap().applied_index, 2);
    expected.apply(2, &send).unwrap();
    assert_eq!(
        replay.latest_applied_digest().unwrap(),
        expected.latest_applied_digest().unwrap()
    );
    assert_domain(&restored, &plain);
}
