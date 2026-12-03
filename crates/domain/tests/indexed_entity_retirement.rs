use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, DurableProposal, DurableProposalError,
    EntityPath, IndexedApplyError, IndexedApplyOutcome, IndexedRetirementProposal, IndexedWriter,
    NamespaceName, QueueConfig, StateMachine, Timestamp, keys,
};
use storage::{Key, MemoryStore, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};
use testkit::{DurableProvider, StoreProvider};

fn namespace() -> NamespaceName {
    NamespaceName::new("n").unwrap()
}

fn queue() -> EntityPath {
    EntityPath::new("q").unwrap()
}

fn at(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn ordinary(kind: CommandKind) -> DurableProposal {
    DurableProposal::unbound(Command::new(namespace(), queue(), at(1), kind))
}

fn create() -> DurableProposal {
    ordinary(CommandKind::CreateQueue {
        config: QueueConfig::default(),
    })
}

fn begin<S: StateStore>(store: &S) -> IndexedRetirementProposal {
    let binding = StateMachine::new(store.clone())
        .bind_entity(&namespace(), &queue())
        .unwrap();
    IndexedRetirementProposal::begin(binding, at(2)).unwrap()
}

fn advance(generation: u64) -> IndexedRetirementProposal {
    IndexedRetirementProposal::continuation(namespace(), queue(), generation, at(3)).unwrap()
}

#[test]
fn frozen_v12_bytes_are_exclusive_and_require_exact_authority() {
    use DurableProposalError as Error;
    let store = MemoryStore::default();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    writer.apply(1, &create()).unwrap();
    let start = begin(&store);
    let continuation = advance(1);
    for (original, literal) in [
        (
            &start,
            b"SWDP\0\0\0\x0c\0\0\0\x08\x01n\x01q\x02\0\0\x01".as_slice(),
        ),
        (
            &continuation,
            b"SWDP\0\0\0\x0c\0\0\0\x07\x01n\x01q\x03\x01\x01".as_slice(),
        ),
    ] {
        let bytes = original.encode().unwrap();
        assert_eq!(bytes, literal);
        assert_eq!(
            &IndexedRetirementProposal::decode(&bytes).unwrap(),
            original
        );
        assert_eq!(
            DurableProposal::decode(&bytes),
            Err(Error::UnsupportedVersion(12))
        );
        assert_eq!(&original.encode().unwrap(), literal);

        let mut extra = bytes.clone();
        extra.push(0);
        assert_eq!(
            IndexedRetirementProposal::decode(&extra),
            Err(Error::Malformed)
        );
        let mut uppercase = bytes.clone();
        uppercase[13] = b'N';
        assert_eq!(
            IndexedRetirementProposal::decode(&uppercase),
            Err(Error::NonCanonical)
        );
        let mut zero_generation = bytes;
        *zero_generation.last_mut().unwrap() = 0;
        assert_eq!(
            IndexedRetirementProposal::decode(&zero_generation),
            Err(Error::InvalidAuthority)
        );
    }
    assert_eq!(
        IndexedRetirementProposal::decode(&create().encode().unwrap()),
        Err(Error::UnsupportedVersion(1)),
    );
    let shadow = queue().dead_letter_queue().unwrap();
    let shadow_binding = StateMachine::new(store)
        .bind_entity(&namespace(), &shadow)
        .unwrap();
    assert_eq!(
        IndexedRetirementProposal::begin(shadow_binding, at(2)),
        Err(Error::InvalidAuthority),
    );
    assert_eq!(
        IndexedRetirementProposal::continuation(namespace(), shadow, 1, at(3)),
        Err(Error::InvalidAuthority),
    );
    assert_eq!(
        IndexedRetirementProposal::decode(&[0; 513]),
        Err(Error::TooLarge),
    );
}

#[test]
fn fjall_indexed_retirement_duplicate_and_reopen_apply_each_page_once() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    writer.apply(1, &create()).unwrap();
    for index in 2..=36 {
        let send = ordinary(CommandKind::Send {
            message_id: format!("message-{index}"),
            body: Vec::new(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        });
        writer.apply(index, &send).unwrap();
    }
    let start = begin(&store);
    let original = start.encode().unwrap();
    let start = IndexedRetirementProposal::decode(&original).unwrap();
    assert_eq!(
        writer.apply_retirement(37, &start).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementStarted { generation: 1 }),
    );
    let hidden = store.snapshot().unwrap();
    let digest = IndexedWriter::<MemoryStore>::retirement_digest(&start).unwrap();
    assert_eq!(writer.latest_applied_digest().unwrap(), Some(digest));
    drop(writer);
    drop(store);

    let store = provider.open().unwrap();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    writer.verify_latest_retirement(&start).unwrap();
    assert_eq!(
        writer.apply_retirement(37, &start).unwrap(),
        IndexedApplyOutcome::AlreadyApplied
    );
    assert_eq!(store.snapshot().unwrap(), hidden);
    let wrong = advance(2);
    assert_eq!(
        writer.apply_retirement(38, &wrong).unwrap(),
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding),
    );
    assert_eq!(writer.applied_index().unwrap(), 38);
    let page = advance(1);
    assert_eq!(
        writer.apply_retirement(38, &page),
        Err(IndexedApplyError::ConflictingProposal { index: 38 }),
    );
    assert_eq!(
        writer.apply_retirement(39, &page).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementProgress {
            deleted: 64,
            complete: false
        }),
    );
    let first_page = store.snapshot().unwrap();
    drop(writer);
    drop(store);

    let store = provider.open().unwrap();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    assert_eq!(
        writer.apply_retirement(39, &page).unwrap(),
        IndexedApplyOutcome::AlreadyApplied
    );
    assert_eq!(store.snapshot().unwrap(), first_page);
    assert_eq!(
        writer.apply_retirement(40, &page).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementProgress {
            deleted: 6,
            complete: true
        }),
    );
    assert_eq!(
        writer.apply_retirement(41, &page).unwrap(),
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding),
    );
    let recreate = DurableProposal::unbound(Command::new(
        namespace(),
        queue(),
        at(4),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    ));
    assert_eq!(
        writer.apply(42, &recreate).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    assert_eq!(
        writer.apply_retirement(43, &start).unwrap(),
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding),
    );
    assert_eq!(
        StateMachine::new(store)
            .bind_entity(&namespace(), &queue())
            .unwrap()
            .generation(),
        2
    );
}

#[derive(Clone)]
struct FailAfterCommit {
    inner: MemoryStore,
}

impl StateStore for FailAfterCommit {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.inner.get(key)
    }
    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        self.inner.apply(batch)?;
        Err(StorageError::LockPoisoned)
    }
    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.inner.snapshot()
    }
    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.inner.scan_from(prefix, start, limit)
    }
}

#[test]
fn bad_retirement_metadata_cannot_checkpoint_and_ambiguous_apply_requires_reopen() {
    let store = MemoryStore::default();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    writer.apply(1, &create()).unwrap();
    let start = begin(&store);
    drop(writer);
    let mut writer = IndexedWriter::open(FailAfterCommit {
        inner: store.clone(),
    })
    .unwrap();
    assert_eq!(
        writer.apply_retirement(2, &start),
        Err(IndexedApplyError::Storage(StorageError::LockPoisoned)),
    );
    assert_eq!(writer.applied_index(), Err(IndexedApplyError::Unusable));
    drop(writer);
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    assert_eq!(
        writer.apply_retirement(2, &start).unwrap(),
        IndexedApplyOutcome::AlreadyApplied
    );
    drop(writer);

    let pending = store.scan_keys(&[0x14], 2).unwrap();
    assert_eq!(pending.len(), 1);
    let job_key = pending.into_iter().next().unwrap();
    store
        .apply(WriteBatch::default().put(job_key, vec![0xff]))
        .unwrap();
    let damaged = store.snapshot().unwrap();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    assert_eq!(
        writer.apply_retirement(3, &advance(1)),
        Err(IndexedApplyError::Domain(
            BrokerError::EntityMetadataCorrupt
        )),
    );
    assert_eq!(writer.applied_index().unwrap(), 2);
    assert_eq!(store.snapshot().unwrap(), damaged);
    assert!(
        store
            .get(&keys::queue_config(&namespace(), &queue()))
            .unwrap()
            .is_none()
    );
}
