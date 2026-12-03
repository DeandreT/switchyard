use super::*;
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

fn interrupt_rewrite(fixture: &Fixture, keys: &BTreeMap<u64, WrappingKey>, i: usize) {
    let mut stopped = StoppedRotatingVoter::reopen(
        &fixture.identity,
        &fixture.entity,
        fixture.identity.voters()[i].id,
        RotatingVoterStore {
            path: &fixture.paths[i],
            active: 1,
            keys,
            index: fixture.index.clone(),
        },
    )
    .unwrap();
    stopped.rotate_to(2).unwrap();
    let rewritten = stopped.rewrite_page(b"").unwrap();
    assert!(rewritten.rewritten > 0 && rewritten.next.is_some());
}

async fn elect(leader: &ApplicationHandle) {
    let before = leader.status().applied_raft;
    timeout(WAIT, leader.campaign().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    eventually(|| {
        leader.driver_status().role == Role::Leader && leader.status().applied_raft > before
    })
    .await;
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
    drop(finish(tasks, &handles).await);

    for (i, keys) in keys[..2].iter().enumerate() {
        interrupt_rewrite(&fixture, keys, i);
    }
    let before: [Image; 3] = array::from_fn(|i| image(&fixture.paths[i]));
    assert!(matches!(
        group(&fixture, &keys, [2, 2, 1], false).await,
        Err(DriverError::Transport(TransportError::ProtectedPeer))
    ));
    assert_eq!(before, array::from_fn(|i| image(&fixture.paths[i])));

    interrupt_rewrite(&fixture, &keys[2], 2);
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

    let reopened = group(&fixture, &keys, [2; 3], false).await.unwrap();
    for (peer, handle) in &reopened {
        assert_original(&fixture, peer, &created, &create, first_context);
        assert_eq!(handle.status().applied_ordinal, created.application_ordinal);
    }
    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    let session = SessionId::new(SESSION).unwrap();
    let send = fixture.proposal(
        2,
        CommandKind::Send {
            message_id: MESSAGE_ID.into(),
            body: BODY.to_vec(),
            time_to_live_millis: None,
            session_id: Some(session.clone()),
            scheduled_enqueue_at: None,
            envelope: None,
        },
    );
    let second_context = b"\xffnew send context";
    let sent = replicate(&handles, &send, second_context).await;
    assert!(matches!(
        sent.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    for (i, peer) in finish(tasks, &handles).await.into_iter().enumerate() {
        assert_original(&fixture, &peer, &sent, &send, second_context);
        let view = peer.0.hub.readonly();
        let ready = keys::session_ready(
            fixture.identity.namespace(),
            &fixture.entity,
            &session,
            SequenceNumber::new(1),
        );
        assert_eq!(view.get(&ready).unwrap().as_deref(), Some(&[][..]));
        drop(peer);
        let f2 = crate::consensus::entry_key(sent.raft_index);
        let current = image(&fixture.paths[i]);
        let (_, frame) = current.records.iter().find(|(key, _)| key == &f2).unwrap();
        assert_eq!(&frame[1..9], &2u64.to_be_bytes());
    }
}

fn assert_original(
    fixture: &Fixture,
    peer: &ProtectedRaftPeer,
    result: &ApplicationResult,
    data: &[u8],
    context: &[u8],
) {
    let hub = &peer.0.hub;
    let store = ConsensusStore::open(
        hub.f2(),
        fixture.identity.clone(),
        peer.0.local,
        options().retained,
    )
    .unwrap();
    assert!(store.hard_state().unwrap().commit >= result.raft_index);
    let entry = store
        .read_entries(result.raft_index, 1)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(entry.data.as_ref(), data);
    assert_eq!(entry.context.as_ref(), context);
    let key = crate::journal::entry_key(result.application_ordinal);
    let view = hub.readonly();
    let row = view.get(&key).unwrap().unwrap();
    assert_eq!(
        crate::journal::decode_entry(&key, &row).unwrap().payload(),
        data
    );
    IndexedWriter::open(view)
        .unwrap()
        .verify_latest_applied(&DurableProposal::decode(data).unwrap())
        .unwrap();
}
