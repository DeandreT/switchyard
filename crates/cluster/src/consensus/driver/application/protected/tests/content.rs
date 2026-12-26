use super::*;
use domain::{
    BrokerError, DeliveryOrigin, MessageContent, MessageRecordFormat, MessageState, ReceiveMode,
    StateMachine,
};
use raft::eraftpb::HardState;
use storage::MemoryStore;

const CONTEXT: &[u8] = b"\0protected AMQP transfer context";
const ANNOTATION: &[u8] = b"retained-annotation";

// Header TTL, message annotations, binary message and correlation IDs,
// optional group-id, then one data section.
pub(super) fn transfer(group: bool, scheduled: Option<u64>) -> Vec<u8> {
    let mut bytes = b"\x00\x53\x70\xc0\x08\x03@@\x70\x00\x00\xea\x60".to_vec();
    let mut map = b"\xa3\x07x-proof\xa1".to_vec();
    map.push(ANNOTATION.len() as u8);
    map.extend(ANNOTATION);
    if let Some(at) = scheduled {
        map.extend(b"\xa3\x1cx-opt-scheduled-enqueue-time\x83");
        map.extend(at.to_be_bytes());
    }
    bytes.extend([
        0,
        0x53,
        0x72,
        0xc1,
        map.len() as u8 + 1,
        if scheduled.is_some() { 4 } else { 2 },
    ]);
    bytes.extend(map);
    let mut properties = b"\xa0\x02\xab\xcd@@@@\xa0\x02\xef\x01".to_vec();
    if group {
        properties.extend(b"@@@@\xa1\x05north");
    }
    bytes.extend([
        0,
        0x53,
        0x73,
        0xc0,
        properties.len() as u8 + 1,
        if group { 11 } else { 6 },
    ]);
    bytes.extend(properties);
    bytes.extend([0, 0x53, 0x75, 0xa0, BODY.len() as u8]);
    bytes.extend(BODY);
    bytes
}

fn send(content: MessageContent) -> CommandKind {
    CommandKind::SendContent { content }
}

fn ordinary(fixture: &Fixture) -> (Vec<u8>, EntityBinding) {
    let create = fixture.proposal(
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_duplicate_detection: true,
                default_time_to_live_millis: Some(90_000),
                ..QueueConfig::default()
            },
        },
    );
    let authority = StateMachine::new(MemoryStore::default());
    authority
        .apply(DurableProposal::decode(&create).unwrap().command())
        .unwrap();
    (
        create,
        authority
            .bind_entity(fixture.identity.namespace(), &fixture.entity)
            .unwrap(),
    )
}

#[tokio::test]
async fn unsupported_content_never_appends_but_domain_refusals_commit() {
    let fixture = Fixture::new();
    let (create, binding) = ordinary(&fixture);
    let (tasks, handles) = launch(fixture.open(true).await);
    let leader = &handles[0];
    elect(leader).await;
    let created = replicate(&handles, &create, b"").await;
    let text = MessageContent::AmqpTextIds(transfer(false, None));
    let grouped = MessageContent::AmqpQueueGroupId(transfer(true, None));
    for content in [text.clone(), grouped.clone()] {
        refuse_before_persist(leader, fixture.proposal(2, send(content))).await;
    }
    // A compact uint0 array projects to 240 KiB. It fits the domain
    // property budget but exceeds this retained fixture's reservation.
    let expanded = MessageContent::AmqpTextIds(
        b"\x00\x53\x74\xc1\x0e\x02\xa1\x01a\xf0\x00\x00\x00\x05\x00\x00\xea\x60\x43".to_vec(),
    );
    assert!(expanded.derive().is_ok());
    for kind in [
        send(expanded),
        send(MessageContent::Raw(Default::default())),
        send(MessageContent::Amqp(transfer(false, None))),
        send(MessageContent::AmqpQueueGroupId(transfer(false, None))),
        CommandKind::SendContentBatch {
            messages: vec![text.clone()],
        },
        send(MessageContent::AmqpTextIds(transfer(false, Some(1)))),
        send(MessageContent::AmqpQueueGroupId(transfer(true, Some(100)))),
    ] {
        let data = bound(&fixture, &binding, 2, kind);
        assert!(checked_original(fixture.identity.namespace(), &fixture.entity, &data).is_err());
        refuse_before_persist(leader, data).await;
    }
    let authority = StateMachine::new(MemoryStore::default());
    authority
        .apply(&fixture.command(
            1,
            CommandKind::CreateTopic {
                config: Default::default(),
            },
        ))
        .unwrap();
    let topic = authority
        .bind_entity(fixture.identity.namespace(), &fixture.entity)
        .unwrap();
    refuse_before_persist(leader, bound(&fixture, &topic, 2, send(text))).await;
    assert_eq!(leader.status().applied_ordinal, created.application_ordinal);
    assert_eq!(leader.status().original_bytes, 0);

    let historical = bound(
        &fixture,
        &binding,
        2,
        send(MessageContent::AmqpTextIds(transfer(true, None))),
    );
    let refused = replicate(&handles, &historical, b"V9").await;
    assert_eq!(refused.raft_index, created.raft_index + 1);
    assert_eq!(
        refused.outcome,
        IndexedApplyOutcome::Refused(BrokerError::SessionNotSupported)
    );
    for content in [
        MessageContent::AmqpTextIds(vec![0xff]),
        MessageContent::AmqpQueueGroupId(vec![0xff]),
    ] {
        let invalid = bound(&fixture, &binding, 3, send(content));
        let result = replicate(&handles, &invalid, b"invalid").await;
        assert!(matches!(
            result.outcome,
            IndexedApplyOutcome::Refused(BrokerError::MessageContent(_))
        ));
    }
    let valid = bound(&fixture, &binding, 4, send(grouped));
    let sent = replicate(&handles, &valid, CONTEXT).await;
    assert_eq!(
        sent.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent {
            sequence: SequenceNumber::new(1)
        })
    );
    drop(finish(tasks, &handles).await);
    for (mut peer, _) in fixture.open(false).await {
        let store = ConsensusStore::open(
            peer.0.hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        assert_original(&peer, &store, &refused, &historical, b"V9");
        assert_original(&peer, &store, &sent, &valid, CONTEXT);
        peer.finish().await;
    }
}

#[tokio::test]
async fn ordinary_content_requires_a_non_session_queue() {
    let fixture = Fixture::new();
    let (_, binding) = ordinary(&fixture);
    let (tasks, handles) = launch(fixture.open(true).await);
    elect(&handles[0]).await;
    replicate(&handles, &fixture.create(), b"").await;
    for content in [
        MessageContent::AmqpTextIds(transfer(false, None)),
        MessageContent::AmqpQueueGroupId(transfer(true, None)),
    ] {
        refuse_before_persist(&handles[0], bound(&fixture, &binding, 2, send(content))).await;
    }
    let valid = bound(
        &fixture,
        &binding,
        2,
        CommandKind::AcceptSession {
            session_id: Some(SessionId::new(SESSION).unwrap()),
            lock_duration_millis: Some(60_000),
        },
    );
    let result = replicate(&handles, &valid, b"session").await;
    assert!(matches!(
        result.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(_))
    ));
    drop(finish(tasks, &handles).await);
}

#[tokio::test]
async fn replay_pending_create_and_content_without_future_queue_state_in_ready() {
    let fixture = Fixture::new();
    let (create, binding) = ordinary(&fixture);
    let grouped = transfer(true, None);
    let originals = [
        create,
        bound(
            &fixture,
            &binding,
            2,
            send(MessageContent::AmqpTextIds(grouped.clone())),
        ),
        bound(
            &fixture,
            &binding,
            3,
            send(MessageContent::AmqpQueueGroupId(grouped.clone())),
        ),
        bound(
            &fixture,
            &binding,
            4,
            send(MessageContent::AmqpTextIds(
                b"\x00\x53\x73\xc0\x04\x01\xa1\x01z\x00\x53\x75\xa0\x01*".to_vec(),
            )),
        ),
    ];
    let entries: Vec<_> = originals
        .iter()
        .enumerate()
        .map(|(i, data)| Entry {
            index: i as u64 + 1,
            term: 1,
            data: data.clone().into(),
            context: vec![0, i as u8].into(),
            ..Entry::default()
        })
        .collect();
    check_entries(fixture.identity.namespace(), &fixture.entity, &entries).unwrap();
    for (i, voter) in fixture.identity.voters().iter().enumerate() {
        let prepared = Prepared::open(
            &fixture.identity,
            &fixture.entity,
            voter.id,
            fixture.store(i, fixture.index.clone()).into(),
            &options(),
            ApplicationLimits::default(),
            true,
        )
        .unwrap();
        let (mut store, _, _, _) = prepared.validated.consume();
        store
            .persist(
                &entries,
                Some(&HardState {
                    term: 1,
                    commit: 4,
                    ..HardState::default()
                }),
            )
            .unwrap();
    }
    for (mut peer, handle) in fixture.open(false).await {
        assert_eq!(handle.status().applied_ordinal, 4);
        let view = peer.0.hub.readonly();
        let store = ConsensusStore::open(
            peer.0.hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        for entry in &entries {
            assert_eq!(
                store.read_entries(entry.index, 1).unwrap(),
                vec![entry.clone()]
            );
            let key = crate::journal::entry_key(entry.index);
            let row = view.get(&key).unwrap().unwrap();
            assert_eq!(
                crate::journal::decode_entry(&key, &row).unwrap().payload(),
                entry.data.as_ref()
            );
        }
        let machine = StateMachine::new(view);
        let message = |n| {
            machine
                .message(
                    fixture.identity.namespace(),
                    &fixture.entity,
                    SequenceNumber::new(n),
                )
                .unwrap()
                .unwrap()
        };
        // Only the V21 original can store the grouped message at time 3.
        let first = message(1);
        assert_eq!(first.enqueued_at, Timestamp::from_millis(3));
        assert_eq!(first.envelope.unwrap().as_bytes(), grouped);
        assert_eq!(message(2).message_id, "z");
        peer.finish().await;
    }
}

#[tokio::test]
async fn retained_admission_rejects_the_previous_fixed_reader_claim() {
    let fixture = Fixture::new();
    let mut claims = array::from_fn(|i| fixture.seed(i, fixture.index.clone()));
    let authority = LocalApplicationIndex::new(
        fixture.identity.namespace().clone(),
        fixture.entity.clone(),
        fixture.index.clone(),
    )
    .unwrap();
    let group = fixture.identity.fingerprint();
    let scope = authority.scope(scope_id(&group, claims[2].voter)).unwrap();
    let store = FixtureStore::recover_fjall(
        &fixture.paths[2],
        scope,
        Some(&fixture.wrapping[2]),
        |key| authority.address(key),
    )
    .unwrap();
    let index = authority
        .attach(Arc::new(Mutex::new(store)), false)
        .unwrap();
    let (profile, previous) = index.local_peer_profile(&group).unwrap();
    assert_eq!(profile, claims[2].profile);
    assert_ne!(previous, claims[2].epoch);
    claims[2].epoch = previous;
    drop(index);
    reject_previous_reader(&fixture, claims, StoreProfile::Fixed).await;
}

pub(super) async fn reject_previous_reader(
    fixture: &Fixture,
    claims: [Claim; 3],
    profile: StoreProfile,
) {
    let voters = fixture.identity.voters();
    let listeners = [
        TcpListener::bind(voters[0].endpoint).await.unwrap(),
        TcpListener::bind(voters[1].endpoint).await.unwrap(),
        TcpListener::bind(voters[2].endpoint).await.unwrap(),
    ];
    assert!(matches!(
        admit_group(
            &fixture.identity,
            listeners,
            claims,
            fixture.keys.clone(),
            WAIT,
            profile
        )
        .await,
        Err(TransportError::ProtectedPeer)
    ));
}

#[tokio::test]
async fn bound_amqp_content_survives_ready_and_locked_reopen() {
    for grouped in [false, true] {
        lifecycle(grouped).await;
    }
}

async fn lifecycle(grouped: bool) {
    let fixture = Fixture::new();
    let ns = fixture.identity.namespace();
    let q = &fixture.entity;
    let (create, binding) = ordinary(&fixture);
    let bytes = transfer(grouped, None);
    let content = if grouped {
        MessageContent::AmqpQueueGroupId(bytes.clone())
    } else {
        MessageContent::AmqpTextIds(bytes.clone())
    };
    let original = bound(&fixture, &binding, 2, send(content));
    assert_eq!(original[7], if grouped { 21 } else { 9 });
    let (tasks, handles) = launch(fixture.open(true).await);
    elect(&handles[0]).await;
    refuse_before_persist(&handles[0], original.clone()).await;
    replicate(&handles, &create, b"").await;
    let sent = replicate(&handles, &original, CONTEXT).await;
    let sequence = SequenceNumber::new(1);
    assert_eq!(
        sent.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence })
    );
    drop(finish(tasks, &handles).await);
    for i in 0..3 {
        for (key, value) in fixture.sealed_rows(i, fixture.index.clone()) {
            for secret in [BODY, ANNOTATION, CONTEXT] {
                assert!(!key.windows(secret.len()).any(|part| part == secret));
                assert!(!value.windows(secret.len()).any(|part| part == secret));
            }
        }
    }

    let reopened = fixture.open(false).await;
    let expires = Timestamp::from_millis(60_002);
    for (peer, handle) in &reopened {
        assert_eq!(handle.status().applied_ordinal, sent.application_ordinal);
        let view = peer.0.hub.readonly();
        let record = StateMachine::new(view.clone())
            .message(ns, q, sequence)
            .unwrap()
            .unwrap();
        assert_eq!(record.format, MessageRecordFormat::V3);
        assert_eq!(record.state, MessageState::Ready);
        assert_eq!(record.message_id, "abcd");
        assert_eq!(record.session_id, None);
        assert_eq!(record.scheduled_enqueue_at, None);
        assert_eq!(record.expires_at, Some(expires));
        assert!(record.body.is_empty());
        let envelope = record.envelope.unwrap();
        assert_eq!(envelope.as_bytes(), bytes);
        let filter = envelope.filter_properties();
        assert_eq!(filter.message_id.as_deref(), Some("ABCD"));
        assert_eq!(filter.correlation_id.as_deref(), Some("EF01"));
        assert_eq!(filter.session_id.as_deref(), grouped.then_some("north"));
        assert!(view.get(&keys::ready(ns, q, sequence)).unwrap().is_some());
        assert!(
            view.get(&keys::duplicate_id(ns, q, "abcd"))
                .unwrap()
                .is_some()
        );
        assert!(
            view.get(&keys::session_ready(
                ns,
                q,
                &SessionId::new("north").unwrap(),
                sequence
            ))
            .unwrap()
            .is_none()
        );
        IndexedWriter::open(view)
            .unwrap()
            .verify_latest_applied(&DurableProposal::decode(&original).unwrap())
            .unwrap();
    }
    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    // Text "abcd" aliases the binary ID for deduplication, even though
    // the Azure filter projection of the binary ID is uppercase.
    let alias = b"\x00\x53\x73\xc0\x07\x01\xa1\x04abcd\x00\x53\x75\xa0\x01*";
    let duplicate = bound(
        &fixture,
        &binding,
        3,
        send(MessageContent::AmqpTextIds(alias.to_vec())),
    );
    let suppressed = replicate(&handles, &duplicate, b"alias").await;
    assert_eq!(
        suppressed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::DuplicateSuppressed {
            sequence: SequenceNumber::new(2)
        })
    );
    let receive = bound(
        &fixture,
        &binding,
        4,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: Some(30_000),
            session: None,
        },
    );
    let received = replicate(&handles, &receive, b"lock").await;
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = &received.outcome
    else {
        panic!("expected AMQP delivery");
    };
    assert_eq!(delivery.sequence, sequence);
    assert_eq!(delivery.session_id, None);
    assert_eq!(delivery.expires_at, Some(expires));
    assert_eq!(delivery.envelope.as_ref().unwrap().as_bytes(), bytes);
    let lock = delivery.lock.unwrap();
    drop(finish(tasks, &handles).await);

    let reopened = fixture.open(false).await;
    for (peer, _) in &reopened {
        let view = peer.0.hub.readonly();
        let record = StateMachine::new(view.clone())
            .message(ns, q, sequence)
            .unwrap()
            .unwrap();
        assert_eq!(record.envelope, delivery.envelope);
        assert_eq!(
            record.state,
            MessageState::Locked {
                token: lock.token,
                locked_until: lock.locked_until,
                origin: DeliveryOrigin::Ready,
            }
        );
        assert!(
            view.get(&keys::lock(ns, q, lock.locked_until, sequence))
                .unwrap()
                .is_some()
        );
        assert!(view.get(&keys::ready(ns, q, sequence)).unwrap().is_none());
    }
    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    let complete = bound(
        &fixture,
        &binding,
        5,
        CommandKind::Complete {
            sequence,
            lock_token: lock.token,
        },
    );
    let completed = replicate(&handles, &complete, b"complete").await;
    assert_eq!(
        completed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    drop(finish(tasks, &handles).await);
    for (mut peer, handle) in fixture.open(false).await {
        let store = ConsensusStore::open(
            peer.0.hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        for (result, data, context) in [
            (&sent, &original, CONTEXT),
            (&suppressed, &duplicate, b"alias"),
            (&received, &receive, b"lock"),
            (&completed, &complete, b"complete"),
        ] {
            assert_original(&peer, &store, result, data, context);
        }
        assert_eq!(
            handle.status().applied_ordinal,
            completed.application_ordinal
        );
        let view = peer.0.hub.readonly();
        assert!(
            view.get(&keys::lock(ns, q, lock.locked_until, sequence))
                .unwrap()
                .is_none()
        );
        for n in [1, 2] {
            assert!(
                view.get(&keys::message(ns, q, SequenceNumber::new(n)))
                    .unwrap()
                    .is_none()
            );
        }
        peer.finish().await;
    }
}
