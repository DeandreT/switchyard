use super::*;
use crate::consensus::driver::application::composition::F2View;
use std::collections::{BTreeMap, BTreeSet};
use storage::encryption::{Error as EnvelopeError, ROTATING_APPLICATION_PROFILE};

#[derive(Debug, Eq, PartialEq)]
struct Image {
    metadata: Vec<(Key, Value)>,
    records: Vec<(Key, Value)>,
}

fn image(path: &Path) -> Image {
    let db = fjall::Database::builder(path).open().unwrap();
    let rows = |name| {
        db.keyspace(name, fjall::KeyspaceCreateOptions::default)
            .unwrap()
            .iter()
            .map(|guard| {
                let (key, value) = guard.into_inner().unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    };
    Image {
        metadata: rows("meta"),
        records: rows("records"),
    }
}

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
    prepared
        .wrapping
        .activate(&mut prepared.physical.lock().unwrap())
        .unwrap();
    let (mut store, hub, applied_raft, _) = prepared.validated.consume();
    assert_eq!(applied_raft, applied.raft_index);
    assert_eq!(store.last_index().unwrap() + 1, committed.index);
    let mut hard = store.hard_state().unwrap();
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
    let mut receipt = handles[0]
        .submit(pending.clone(), pending_context.to_vec(), created.term)
        .unwrap();
    let committed = timeout(WAIT, receipt.wait()).await.unwrap().unwrap();
    assert!(matches!(
        committed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    timeout(WAIT, async {
        while handles[2].status().applied_raft < committed.raft_index {
            handles[0].tick().unwrap().wait().await.unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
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
    assert!(matches!(
        group(&fixture, &keys, [2, 2, 1], false).await,
        Err(DriverError::Transport(TransportError::ProtectedPeer))
    ));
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
    let old = keys[2].remove(&1).unwrap();
    assert!(matches!(
        group(&fixture, &keys, [2; 3], false).await,
        Err(DriverError::Application(ApplicationError::Protected(
            FixtureError::Envelope(EnvelopeError::KeyUnavailable)
        )))
    ));
    assert_eq!(before, array::from_fn(|i| image(&fixture.paths[i])));
    keys[2].insert(1, old);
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
    let reopened = group(&fixture, &keys, [2; 3], false).await.unwrap();
    for (peer, handle) in &reopened {
        assert_rotated_original(&fixture, peer, &created, &create, first_context);
        assert_rotated_original(&fixture, peer, &committed, &pending, pending_context);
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
        if i == 0 {
            assert_eq!(peer.0.transport_status().report.refused, 2);
        }
        assert_rotated_original(&fixture, &peer, &sent, &send, second_context);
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
        drop(peer);
        let f2 = crate::consensus::entry_key(sent.raft_index);
        let current = image(&fixture.paths[i]);
        let (_, frame) = current.records.iter().find(|(key, _)| key == &f2).unwrap();
        assert_eq!(&frame[1..9], &2u64.to_be_bytes());
    }
    refuse_full_inventory(&fixture, &mut keys).await;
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

fn assert_rotated_original(
    fixture: &Fixture,
    peer: &ProtectedRaftPeer,
    result: &ApplicationResult,
    data: &[u8],
    context: &[u8],
) {
    let store = open_f2(fixture, peer);
    assert!(store.hard_state().unwrap().commit >= result.raft_index);
    let entry = store
        .read_entries(result.raft_index, 1)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(entry.data.as_ref(), data);
    assert_eq!(entry.context.as_ref(), context);
    let key = crate::journal::entry_key(result.application_ordinal);
    let view = peer.0.hub.readonly();
    let row = view.get(&key).unwrap().unwrap();
    assert_eq!(
        crate::journal::decode_entry(&key, &row).unwrap().payload(),
        data
    );
}

fn assert_checkpoint(peer: &ProtectedRaftPeer, original: &[u8]) {
    IndexedWriter::open(peer.0.hub.readonly())
        .unwrap()
        .verify_latest_applied(&DurableProposal::decode(original).unwrap())
        .unwrap();
}
