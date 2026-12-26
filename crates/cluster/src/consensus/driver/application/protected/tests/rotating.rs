use super::*;
use crate::consensus::driver::application::composition::F2View;
use std::collections::{BTreeMap, BTreeSet};
use storage::encryption::{
    Error as EnvelopeError, FixtureKeyOperations, ROTATING_APPLICATION_PROFILE, RotationContext,
    RotationOperations, RotationTag, WrappedDataKey, WrappingContext, WrappingFailure,
};

mod replica_tls;

fn stores<'a>(
    fixture: &'a Fixture,
    keys: &'a [BTreeMap<u64, WrappingKey>; 3],
    active: [u64; 3],
) -> [RotatingVoterStore<'a>; 3] {
    array::from_fn(|i| RotatingVoterStore {
        path: &fixture.paths[i],
        active: active[i],
        keys: &keys[i],
        index: fixture.index.clone(),
    })
}

async fn group(
    fixture: &Fixture,
    keys: &[BTreeMap<u64, WrappingKey>; 3],
    active: [u64; 3],
    fresh: bool,
) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
    bind_rotating_group(
        fixture.identity.clone(),
        fixture.entity.clone(),
        stores(fixture, keys, active),
        fixture.keys.clone(),
        fresh,
    )
    .await
}

fn interrupt_rewrite(
    fixture: &Fixture,
    keys: &[BTreeMap<u64, WrappingKey>; 3],
    active: [u64; 3],
    i: usize,
) {
    let mut stopped = StoppedRotatingVoter::reopen(
        &fixture.identity,
        &fixture.entity,
        fixture.identity.voters()[i].id,
        stores(fixture, keys, active),
    )
    .unwrap();
    for (j, path) in fixture.paths.iter().enumerate() {
        if j != i {
            assert!(fjall::Database::builder(path).open().is_err());
        }
    }
    stopped.rotate_to(2).unwrap();
    let rewritten = stopped.rewrite_page(b"").unwrap();
    assert!(rewritten.rewritten > 0 && rewritten.next.is_some());
}

fn send(fixture: &Fixture, time: u64, message_id: &str, session: &SessionId) -> Vec<u8> {
    fixture.proposal(
        time,
        CommandKind::Send {
            message_id: message_id.into(),
            body: BODY.to_vec(),
            time_to_live_millis: None,
            session_id: Some(session.clone()),
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )
}

fn open_f2(fixture: &Fixture, peer: &ProtectedRaftPeer) -> ConsensusStore<F2View> {
    ConsensusStore::open(
        peer.0.hub.f2(),
        fixture.identity.clone(),
        peer.0.local,
        options().retained,
    )
    .unwrap()
}

fn install_pending(
    fixture: &Fixture,
    input: RotatingVoterStore<'_>,
    committed: Entry,
    applied: &ApplicationResult,
) -> Claim {
    let prepared = Prepared::open(
        &fixture.identity,
        &fixture.entity,
        fixture.identity.voters()[1].id,
        input.into(),
        &options(),
        ApplicationLimits::default(),
        false,
    )
    .unwrap();
    let claim = prepared.claim;
    let StoreWrapping::Rotating(wrapping) = &prepared.wrapping else {
        panic!("expected rotating store");
    };
    prepared
        .physical
        .lock()
        .unwrap()
        .prepare_rotation_activation(wrapping.operations())
        .unwrap()
        .publish()
        .unwrap();
    let (mut store, hub, applied_raft, _) = prepared.validated.consume();
    assert_eq!(applied_raft, applied.raft_index);
    assert_eq!(store.last_index().unwrap() + 1, committed.index);
    let mut hard = store.hard_state().unwrap().clone();
    assert_eq!(hard.term, committed.term);
    hard.commit = committed.index;
    // Copy the actual quorum entry at the F2 persistence boundary. Leave
    // this voter's F0/F1/domain state at the earlier applied frontier.
    store.persist(&[committed], Some(&hard)).unwrap();
    let journal = Journal::open(hub.readonly()).unwrap();
    assert_eq!(
        journal.last_appended_index().unwrap(),
        applied.application_ordinal
    );
    assert_eq!(
        IndexedWriter::open(hub.readonly())
            .unwrap()
            .applied_index()
            .unwrap(),
        applied.application_ordinal
    );
    claim
}

#[tokio::test]
async fn rotating_group_reopens_mixed_versions_and_rejects_missing_or_mismatched_keys() {
    let fixture = Fixture::new();
    let mut keys = array::from_fn(|_| {
        BTreeMap::from([
            (1, WrappingKey::generate(1).unwrap()),
            (2, WrappingKey::generate(2).unwrap()),
        ])
    });
    let (tasks, handles) = launch(group(&fixture, &keys, [1; 3], true).await.unwrap());
    elect(&handles[0]).await;
    let create = fixture.create();
    let first_context = b"\0retained create context";
    let created = replicate(&handles, &create, first_context).await;
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    handles[1].retire();
    eventually(|| handles[1].driver_status().finished).await;
    let session = SessionId::new(SESSION).unwrap();
    let pending = send(&fixture, 2, "before-rotation", &session);
    let pending_context = b"\0committed before rotation";
    let quorum_handles = [handles[0].clone(), handles[2].clone()];
    let committed = replicate(&quorum_handles, &pending, pending_context).await;
    assert!(matches!(
        committed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    let [leader, stopped, later] = finish(tasks, &handles).await;
    let quorum = open_f2(&fixture, &leader);
    assert_eq!(quorum.hard_state().unwrap().commit, committed.raft_index);
    let entry = quorum
        .read_entries(committed.raft_index, 1)
        .unwrap()
        .pop()
        .unwrap();
    drop((quorum, leader, stopped));

    let before = image(&fixture.paths[0]);
    // The final directory is still owned even though its driver has finished.
    assert!(
        StoppedRotatingVoter::reopen(
            &fixture.identity,
            &fixture.entity,
            fixture.identity.voters()[0].id,
            stores(&fixture, &keys, [1; 3]),
        )
        .is_err()
    );
    assert_eq!(before, image(&fixture.paths[0]));
    drop(later);
    let [_, stopped, _] = stores(&fixture, &keys, [1; 3]);
    let stale = install_pending(&fixture, stopped, entry, &created);

    interrupt_rewrite(&fixture, &keys, [1, 1, 1], 0);
    interrupt_rewrite(&fixture, &keys, [2, 1, 1], 1);
    let before: [Image; 3] = array::from_fn(|i| image(&fixture.paths[i]));
    let mut attempt = ReopenEvidence::default();
    assert!(matches!(
        bind(
            fixture.identity.clone(),
            fixture.entity.clone(),
            stores(&fixture, &keys, [2, 2, 1]).map(Into::into),
            fixture.keys.clone(),
            false,
            StoreProfile::Rotating,
            &mut attempt
        )
        .await,
        Err(DriverError::Transport(TransportError::ProtectedPeer))
    ));
    assert_eq!(attempt.stage, ReopenStage::PeerRefused);
    assert_eq!((attempt.published, attempt.recovery_calls), (0, 0));
    assert_eq!(before, array::from_fn(|i| image(&fixture.paths[i])));

    interrupt_rewrite(&fixture, &keys, [2, 2, 1], 2);
    let before: [Image; 3] = array::from_fn(|i| image(&fixture.paths[i]));
    for image in &before {
        assert!(image.metadata.contains(&(
            b"format_version".to_vec(),
            ROTATING_APPLICATION_PROFILE.to_be_bytes().to_vec(),
        )));
        let versions: BTreeSet<_> = image
            .records
            .iter()
            .map(|(_, frame)| u64::from_be_bytes(frame[1..9].try_into().unwrap()))
            .collect();
        assert_eq!(versions, BTreeSet::from([1, 2]));
    }
    for version in [1, 2] {
        let old = keys[2].remove(&version).unwrap();
        assert!(matches!(
            bind(
                fixture.identity.clone(),
                fixture.entity.clone(),
                stores(&fixture, &keys, [2; 3]).map(Into::into),
                fixture.keys.clone(),
                false,
                StoreProfile::Rotating,
                &mut attempt
            )
            .await,
            Err(DriverError::Application(ApplicationError::Protected(
                FixtureError::Envelope(EnvelopeError::KeyUnavailable)
            )))
        ));
        assert_eq!(before, array::from_fn(|i| image(&fixture.paths[i])));
        assert_eq!(attempt.stage, ReopenStage::InventoryKeyRefused);
        assert_eq!((attempt.published, attempt.recovery_calls), (0, 0));
        keys[2].insert(version, old);
    }
    assert!(matches!(
        fixture
            .group(
                false,
                array::from_fn(|_| fixture.index.clone()),
                fixture.keys.clone()
            )
            .await,
        Err(DriverError::Application(ApplicationError::Protected(
            FixtureError::Envelope(EnvelopeError::Storage(
                storage::StorageError::UnsupportedStoreFormat {
                    found: ROTATING_APPLICATION_PROFILE,
                    expected: storage::encryption::APPLICATION_PROFILE,
                }
            ))
        )))
    ));
    assert_eq!(before, array::from_fn(|i| image(&fixture.paths[i])));

    let [_, input, _] = stores(&fixture, &keys, [2; 3]);
    let current = Prepared::open(
        &fixture.identity,
        &fixture.entity,
        stale.voter,
        input.into(),
        &options(),
        ApplicationLimits::default(),
        false,
    )
    .unwrap()
    .claim;
    assert_ne!(current.epoch, stale.epoch);
    let reopened = retry_operation_only_restart(&fixture, &keys, &before).await;
    for (peer, handle) in &reopened {
        let retained = open_f2(&fixture, peer);
        assert_original(peer, &retained, &created, &create, first_context);
        assert_original(peer, &retained, &committed, &pending, pending_context);
        let status = handle.status();
        assert_eq!(status.committed_raft, committed.raft_index);
        assert_eq!(status.applied_raft, committed.raft_index);
        assert_eq!(status.projected, committed.application_ordinal);
        assert_eq!(status.projected_commit, committed.application_ordinal);
        assert_eq!(status.applied_ordinal, committed.application_ordinal);
        assert_checkpoint(peer, &pending);
    }
    let (tasks, handles) = launch(reopened);
    let endpoint = fixture.identity.voters()[0].endpoint;
    let fixed = Claim {
        profile: storage::encryption::APPLICATION_PROFILE,
        ..current
    };
    for claim in [stale, fixed] {
        timeout(WAIT, async {
            let mut stream = TcpStream::connect(endpoint).await.unwrap();
            crate::transport::protected::write_test_hello(&mut stream, claim)
                .await
                .unwrap();
            expect_peer_closed(&mut stream).await;
        })
        .await
        .unwrap();
    }
    elect(&handles[0]).await;
    let send = send(&fixture, 3, MESSAGE_ID, &session);
    let second_context = b"\xffnew send context";
    let sent = replicate(&handles, &send, second_context).await;
    assert!(matches!(
        sent.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    for (i, peer) in finish(tasks, &handles).await.into_iter().enumerate() {
        let retained = open_f2(&fixture, &peer);
        assert_eq!(retained.hard_state().unwrap().commit, sent.raft_index);
        assert_original(&peer, &retained, &sent, &send, second_context);
        assert_checkpoint(&peer, &send);
        let ready = keys::session_ready(
            fixture.identity.namespace(),
            &fixture.entity,
            &session,
            SequenceNumber::new(2),
        );
        assert_eq!(
            peer.0.hub.readonly().get(&ready).unwrap().as_deref(),
            Some(&[][..])
        );
        drop((retained, peer));
        let f2 = crate::consensus::entry_key(sent.raft_index);
        let current = image(&fixture.paths[i]);
        let (_, frame) = current.records.iter().find(|(key, _)| key == &f2).unwrap();
        assert_eq!(&frame[1..9], &2u64.to_be_bytes());
    }
    refuse_full_inventory(&fixture, &mut keys).await;
}

#[tokio::test]
async fn injected_operations_bootstrap_and_rotate_stopped_voters() {
    let fixture = Fixture::new();
    let keys: [_; 3] = array::from_fn(|_| {
        BTreeMap::from([
            (1, WrappingKey::generate(1).unwrap()),
            (2, WrappingKey::generate(2).unwrap()),
        ])
    });
    let operations = keys.each_ref().map(FixtureKeyOperations);
    let inputs = |active: [u64; 3]| {
        array::from_fn(|i| RotatingProviderVoterStore {
            path: &fixture.paths[i],
            active: active[i],
            operations: &operations[i],
            index: fixture.index.clone(),
        })
    };
    let create = |stores| {
        create_rotating_group_with_provider(
            fixture.identity.clone(),
            fixture.entity.clone(),
            stores,
            fixture.keys.clone(),
        )
    };
    assert!(matches!(
        create(inputs([1, 1, 2])).await,
        Err(DriverError::Transport(TransportError::ProtectedPeer))
    ));
    assert!(fixture.paths.iter().all(|path| !path.exists()));
    let (tasks, handles) = launch(create(inputs([1; 3])).await.unwrap());
    elect(&handles[0]).await;
    let original = fixture.create();
    let context = b"created through operations";
    let created = replicate(&handles, &original, context).await;
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    drop(finish(tasks, &handles).await);

    let maintain = |i: usize, stores| {
        StoppedRotatingVoter::reopen_with_provider(
            &fixture.identity,
            &fixture.entity,
            fixture.identity.voters()[i].id,
            stores,
        )
    };
    let images = || array::from_fn::<_, 3, _>(|i| image(&fixture.paths[i]));
    let before = images();
    assert!(matches!(
        maintain(0, inputs([1, 1, 2])),
        Err(ApplicationError::Corrupt(
            "unexpected active wrapping version"
        ))
    ));
    assert_eq!(before, images());
    let mut wrong = inputs([1; 3]);
    wrong[2].operations = &operations[0];
    assert!(matches!(
        maintain(0, wrong),
        Err(ApplicationError::Protected(FixtureError::Envelope(
            EnvelopeError::Corrupt
        )))
    ));
    assert_eq!(before, images());
    let empty = BTreeMap::<u64, WrappingKey>::new();
    let unavailable = FixtureKeyOperations(&empty);
    let mut missing = inputs([1; 3]);
    missing[2].operations = &unavailable;
    assert!(matches!(
        maintain(0, missing),
        Err(ApplicationError::Protected(FixtureError::Envelope(
            EnvelopeError::KeyUnavailable
        )))
    ));
    assert_eq!(before, images());

    let mut active = [1; 3];
    for i in 0..3 {
        let mut stopped = maintain(i, inputs(active)).unwrap();
        assert!(matches!(
            stopped.rotate_to(3),
            Err(ApplicationError::Protected(FixtureError::Envelope(
                EnvelopeError::KeyUnavailable
            )))
        ));
        stopped.rotate_to(2).unwrap();
        let page = stopped.rewrite_page(b"").unwrap();
        assert!(page.rewritten > 0 && page.next.is_some());
        active[i] = 2;
    }
    for image in images() {
        let versions: BTreeSet<_> = image
            .records
            .iter()
            .map(|(_, frame)| u64::from_be_bytes(frame[1..9].try_into().unwrap()))
            .collect();
        assert_eq!(versions, BTreeSet::from([1, 2]));
    }
    let reopened = reopen_rotating_group_with_provider(
        fixture.identity.clone(),
        fixture.entity.clone(),
        inputs(active),
        fixture.keys.clone(),
    )
    .await
    .unwrap();
    for (peer, _) in &reopened {
        assert_original(peer, &open_f2(&fixture, peer), &created, &original, context);
        assert_checkpoint(peer, &original);
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Operation {
    Verify(usize),
    Wrap(usize),
}

struct RestartOperations<'a> {
    keys: FixtureKeyOperations<'a, BTreeMap<u64, WrappingKey>>,
    voter: usize,
    store_id: [u8; 32],
    events: &'a Mutex<Vec<Operation>>,
    refuse_wrap: bool,
}

impl WrappingOperations for RestartOperations<'_> {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        data_key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        assert_eq!(context.store_id(), &self.store_id);
        assert_eq!(context.version(), 2);
        self.events
            .lock()
            .unwrap()
            .push(Operation::Wrap(self.voter));
        if self.refuse_wrap {
            return Err(WrappingFailure::Unavailable);
        }
        self.keys.wrap(context, data_key)
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        data_key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        assert_eq!(context.store_id(), &self.store_id);
        self.keys.unwrap(context, wrapped, data_key)
    }
}

impl RotationOperations for RestartOperations<'_> {
    fn sign_rotation(
        &self,
        _: &RotationContext<'_>,
        _: &[u8],
    ) -> Result<RotationTag, WrappingFailure> {
        panic!("restart must publish the verified retained control tag")
    }

    fn verify_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
        tag: &RotationTag,
    ) -> Result<(), WrappingFailure> {
        assert_eq!(context.store_id(), &self.store_id);
        assert_eq!(context.version(), 2);
        self.events
            .lock()
            .unwrap()
            .push(Operation::Verify(self.voter));
        self.keys.verify_rotation(context, bytes, tag)
    }
}

async fn retry_operation_only_restart(
    fixture: &Fixture,
    keys: &[BTreeMap<u64, WrappingKey>; 3],
    before: &[Image; 3],
) -> [(ProtectedRaftPeer, ApplicationHandle); 3] {
    let events = Mutex::new(Vec::new());
    let expected = [
        Operation::Verify(0),
        Operation::Verify(1),
        Operation::Verify(2),
        Operation::Verify(0),
        Operation::Wrap(0),
        Operation::Verify(1),
        Operation::Wrap(1),
        Operation::Verify(2),
        Operation::Wrap(2),
    ];
    let mut evidence = ReopenEvidence::default();
    for refuse in [true, false] {
        let operations: [_; 3] = array::from_fn(|i| RestartOperations {
            keys: FixtureKeyOperations(&keys[i]),
            voter: i,
            store_id: scope_id(
                &fixture.identity.fingerprint(),
                fixture.identity.voters()[i].id,
            ),
            events: &events,
            refuse_wrap: refuse && i == 2,
        });
        let stores = array::from_fn(|i| RotatingProviderVoterStore {
            path: &fixture.paths[i],
            active: 2,
            operations: &operations[i],
            index: fixture.index.clone(),
        });
        let result = observe_rotating_reopen(
            fixture.identity.clone(),
            fixture.entity.clone(),
            stores,
            fixture.keys.clone(),
            &mut evidence,
        )
        .await;
        let (stage, started) = evidence.observation();
        assert!(started.is_some());
        assert_eq!(std::mem::take(&mut *events.lock().unwrap()), expected);
        if !refuse {
            assert_eq!(stage, ReopenStage::Recovered);
            assert_eq!((evidence.published, evidence.recovery_calls), (3, 3));
            return result.unwrap();
        }
        assert_eq!(stage, ReopenStage::WriterKeyRefused);
        assert_eq!((evidence.published, evidence.recovery_calls), (0, 0));
        assert!(matches!(
            result,
            Err(DriverError::Application(ApplicationError::Protected(
                FixtureError::Envelope(EnvelopeError::KeyUnavailable)
            )))
        ));
        assert_eq!(*before, array::from_fn(|i| image(&fixture.paths[i])));
    }
    unreachable!("second attempt returns the reopened group")
}

#[tokio::test]
async fn interrupted_writer_publication_is_not_a_group_or_a_rollback() {
    let fixture = Fixture::new();
    let keys = array::from_fn(|_| BTreeMap::from([(1, WrappingKey::generate(1).unwrap())]));
    let (tasks, handles) = launch(group(&fixture, &keys, [1; 3], true).await.unwrap());
    drop(finish(tasks, &handles).await);
    let before: [Image; 3] = array::from_fn(|i| image(&fixture.paths[i]));
    let mut attempt = ReopenEvidence {
        interrupt_after_first: true,
        ..Default::default()
    };
    let result = bind(
        fixture.identity.clone(),
        fixture.entity.clone(),
        stores(&fixture, &keys, [1; 3]).map(Into::into),
        fixture.keys.clone(),
        false,
        StoreProfile::Rotating,
        &mut attempt,
    )
    .await;
    assert!(matches!(
        result,
        Err(DriverError::Application(ApplicationError::Unknown))
    ));
    assert_eq!(attempt.stage, ReopenStage::Publishing);
    assert_eq!((attempt.published, attempt.recovery_calls), (1, 0));
    assert_ne!(before[0], image(&fixture.paths[0]));
    for i in [1, 2] {
        assert_eq!(before[i], image(&fixture.paths[i]));
    }
    // Only an explicit new authorized reopen can validate the mixed images.
    let (tasks, handles) = launch(group(&fixture, &keys, [1; 3], false).await.unwrap());
    elect(&handles[0]).await;
    drop(finish(tasks, &handles).await);
}

async fn refuse_full_inventory(fixture: &Fixture, keys: &mut [BTreeMap<u64, WrappingKey>; 3]) {
    const FIRST_NEW_VERSION: u64 = 3;
    const LAST_VERSION: u64 = 65;
    keys[2]
        .extend((FIRST_NEW_VERSION..=LAST_VERSION).map(|v| (v, WrappingKey::generate(v).unwrap())));
    let voters = fixture.identity.voters();
    let mut last = StoppedRotatingVoter::reopen(
        &fixture.identity,
        &fixture.entity,
        voters[2].id,
        stores(fixture, keys, [2; 3]),
    )
    .unwrap();
    let mut active = 2;
    for version in FIRST_NEW_VERSION..=LAST_VERSION {
        match last.rotate_to(version) {
            Ok(()) => active = version,
            Err(ApplicationError::Protected(FixtureError::Envelope(EnvelopeError::Limit))) => break,
            Err(error) => panic!("unexpected rotation failure: {error}"),
        }
    }
    assert!(
        (FIRST_NEW_VERSION..LAST_VERSION).contains(&active),
        "expected a full key inventory"
    );
    drop(last);
    let mut versions = [2, 2, active];
    for i in 0..2 {
        keys[i].insert(active, WrappingKey::generate(active).unwrap());
        StoppedRotatingVoter::reopen(
            &fixture.identity,
            &fixture.entity,
            voters[i].id,
            stores(fixture, keys, versions),
        )
        .unwrap()
        .rotate_to(active)
        .unwrap();
        versions[i] = active;
    }
    let before: [Image; 3] = array::from_fn(|i| image(&fixture.paths[i]));
    assert!(matches!(
        group(fixture, keys, versions, false).await,
        Err(DriverError::Application(ApplicationError::Protected(
            FixtureError::Envelope(EnvelopeError::Limit)
        )))
    ));
    assert_eq!(before, array::from_fn(|i| image(&fixture.paths[i])));
}

fn assert_checkpoint(peer: &ProtectedRaftPeer, original: &[u8]) {
    IndexedWriter::open(peer.0.hub.readonly())
        .unwrap()
        .verify_latest_applied(&DurableProposal::decode(original).unwrap())
        .unwrap();
}

#[tokio::test]
async fn rotating_content_rejects_previous_reader_with_matching_wrapping_version() {
    let fixture = Fixture::new();
    let keys = array::from_fn(|_| BTreeMap::from([(1, WrappingKey::generate(1).unwrap())]));
    let prepared = prepare_group(
        &fixture.identity,
        &fixture.entity,
        stores(&fixture, &keys, [1; 3]).map(StoreInput::from),
        &options(),
        ApplicationLimits::default(),
        true,
    )
    .unwrap();
    let mut claims = array::from_fn(|i| prepared[i].claim);
    let authority = LocalApplicationIndex::new(
        fixture.identity.namespace().clone(),
        fixture.entity.clone(),
        fixture.index.clone(),
    )
    .unwrap();
    let index = authority
        .attach(prepared[2].physical.clone(), false)
        .unwrap();
    let (profile, epoch) = index
        .local_peer_profile(&fixture.identity.fingerprint())
        .unwrap();
    assert_eq!(profile, ROTATING_APPLICATION_PROFILE);
    // Reproduce the previous retained reader's compatibility field.
    let mut previous = Sha256::new();
    previous.update(b"switchyard rotating raft compatibility v1\0");
    previous.update(epoch);
    previous.update(1u64.to_be_bytes());
    claims[2].epoch = previous.finalize().into();
    assert_ne!(claims[2].epoch, prepared[2].claim.epoch);
    super::content::reject_previous_reader(&fixture, claims, StoreProfile::Rotating).await;
}

#[tokio::test]
async fn rotating_v21_content_reopens_and_settles_near_the_retained_limit() {
    use domain::{MessageContent, MessageRecordFormat, MessageState, ReceiveMode, StateMachine};

    let fixture = Fixture::new();
    let ns = fixture.identity.namespace();
    let q = &fixture.entity;
    let keys = array::from_fn(|_| BTreeMap::from([(1, WrappingKey::generate(1).unwrap())]));
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let authority = StateMachine::new(storage::MemoryStore::default());
    authority
        .apply(&fixture.command(1, create.clone()))
        .unwrap();
    let binding = authority.bind_entity(ns, q).unwrap();
    let (tasks, handles) = launch(group(&fixture, &keys, [1; 3], true).await.unwrap());
    elect(&handles[0]).await;
    replicate(&handles, &fixture.proposal(1, create), b"").await;
    let mut sent = Vec::new();
    for i in 1..=16u8 {
        // Append a second data section (binary32). Each transfer still fits
        // the default 256 KiB queue, with distinct payload and Raft context.
        let mut bytes = super::content::transfer(true, None);
        let size = 248 * 1024u32;
        bytes.extend([0, 0x53, 0x75, 0xb0]);
        bytes.extend(size.to_be_bytes());
        bytes.resize(bytes.len() + size as usize, i);
        let original = bound(
            &fixture,
            &binding,
            u64::from(i) + 1,
            CommandKind::SendContent {
                content: MessageContent::AmqpQueueGroupId(bytes.clone()),
            },
        );
        let result = replicate(&handles, &original, &[i]).await;
        let sequence = SequenceNumber::new(i.into());
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence })
        );
        sent.push((i, sequence, bytes, original, result));
    }
    drop(finish(tasks, &handles).await);

    let reopened = group(&fixture, &keys, [1; 3], false).await.unwrap();
    for (peer, _) in &reopened {
        let store = open_f2(&fixture, peer);
        assert!(store.retained_bytes().unwrap() > options().retained.max_bytes * 96 / 100);
        let machine = StateMachine::new(peer.0.hub.readonly());
        for (i, sequence, bytes, original, result) in &sent {
            assert_original(peer, &store, result, original, &[*i]);
            let record = machine.message(ns, q, *sequence).unwrap().unwrap();
            assert_eq!(record.format, MessageRecordFormat::V3);
            assert_eq!(record.state, MessageState::Ready);
            assert_eq!(record.session_id, None);
            let envelope = record.envelope.unwrap();
            assert_eq!(envelope.as_bytes(), bytes.as_slice());
            let projection = envelope.filter_properties();
            assert_eq!(projection.message_id.as_deref(), Some("ABCD"));
            assert_eq!(projection.session_id.as_deref(), Some("north"));
        }
    }

    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    let receive = bound(
        &fixture,
        &binding,
        18,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: Some(30_000),
            session: None,
        },
    );
    let received = replicate(&handles, &receive, b"lock").await;
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = received.outcome
    else {
        panic!("expected the first large V21 transfer");
    };
    assert_eq!(delivery.sequence, sent[0].1);
    assert_eq!(delivery.envelope.unwrap().as_bytes(), sent[0].2.as_slice());
    let lock = delivery.lock.unwrap();
    let complete = bound(
        &fixture,
        &binding,
        19,
        CommandKind::Complete {
            sequence: delivery.sequence,
            lock_token: lock.token,
        },
    );
    let completed = replicate(&handles, &complete, b"complete").await;
    assert_eq!(
        completed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    drop(finish(tasks, &handles).await);
    for (mut peer, _) in group(&fixture, &keys, [1; 3], false).await.unwrap() {
        assert_checkpoint(&peer, &complete);
        let view = peer.0.hub.readonly();
        assert!(
            view.get(&keys::message(ns, q, delivery.sequence))
                .unwrap()
                .is_none()
        );
        assert!(
            view.get(&keys::lock(ns, q, lock.locked_until, delivery.sequence))
                .unwrap()
                .is_none()
        );
        assert!(view.get(&keys::ready(ns, q, sent[1].1)).unwrap().is_some());
        peer.finish().await;
    }
}
