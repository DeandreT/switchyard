use super::*;
use domain::{
    BrokerError, Delivery, DeliveryOrigin, LockToken, MessageState, ReceiveMode, SessionDelivery,
    SessionHold, StateMachine,
};
use storage::{ConsensusBackend, MemoryStore};

fn receive(mode: ReceiveMode, session: Option<SessionHold>) -> CommandKind {
    CommandKind::Receive {
        mode,
        lock_duration_millis: Some(60_000),
        session,
    }
}

fn complete(sequence: SequenceNumber, lock_token: LockToken) -> CommandKind {
    CommandKind::Complete {
        sequence,
        lock_token,
    }
}

fn send(message_id: &str, session_id: Option<SessionId>) -> CommandKind {
    CommandKind::Send {
        message_id: message_id.into(),
        body: BODY.to_vec(),
        time_to_live_millis: None,
        session_id,
        scheduled_enqueue_at: None,
        envelope: None,
    }
}

fn assert_lock(fixture: &Fixture, peer: &ProtectedRaftPeer, delivery: &Delivery) {
    let namespace = fixture.identity.namespace();
    let entity = &fixture.entity;
    let view = peer.0.hub.readonly();
    let record = StateMachine::new(view.clone())
        .message(namespace, entity, delivery.sequence)
        .unwrap()
        .unwrap();
    let lock = delivery.lock.unwrap();
    assert_eq!(record.body, delivery.body);
    assert_eq!(record.message_id, delivery.message_id);
    assert_eq!(record.delivery_count, 1);
    assert_eq!(
        record.state,
        MessageState::Locked {
            token: lock.token,
            locked_until: lock.locked_until,
            origin: DeliveryOrigin::Ready,
        }
    );
    assert_eq!(
        view.get(&keys::lock(
            namespace,
            entity,
            lock.locked_until,
            delivery.sequence
        ))
        .unwrap()
        .as_deref(),
        Some(&[][..])
    );
    assert_eq!(
        view.get(&keys::ready(namespace, entity, delivery.sequence))
            .unwrap(),
        None
    );
}

fn assert_original<B: ConsensusBackend>(
    peer: &ProtectedRaftPeer,
    store: &ConsensusStore<B>,
    result: &ApplicationResult,
    original: &[u8],
    context: &[u8],
) {
    let entry = store
        .read_entries(result.raft_index, 1)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(entry.data.as_ref(), original);
    assert_eq!(entry.context.as_ref(), context);
    let key = crate::journal::entry_key(result.application_ordinal);
    let row = peer.0.hub.readonly().get(&key).unwrap().unwrap();
    assert_eq!(
        crate::journal::decode_entry(&key, &row).unwrap().payload(),
        original
    );
}

#[tokio::test]
async fn ordinary_receive_and_completion_survive_protected_fjall_reopen() {
    let fixture = Fixture::new();
    let namespace = fixture.identity.namespace();
    let entity = &fixture.entity;
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let authority = StateMachine::new(MemoryStore::default());
    authority
        .apply(&fixture.command(1, create.clone()))
        .unwrap();
    let binding = authority.bind_entity(namespace, entity).unwrap();
    let peek_lock = || receive(ReceiveMode::PeekLock, None);
    let first_receive = bound(&fixture, &binding, 4, peek_lock());
    let second_receive = bound(&fixture, &binding, 5, peek_lock());

    let (tasks, handles) = launch(fixture.open(true).await);
    elect(&handles[0]).await;
    refuse_before_persist(&handles[0], first_receive.clone()).await;
    let created = replicate(&handles, &fixture.proposal(1, create.clone()), b"").await;
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    for (time, id) in [(2, MESSAGE_ID), (3, "second-protected-message")] {
        let sent = replicate(&handles, &fixture.proposal(time, send(id, None)), b"").await;
        assert!(matches!(
            sent.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
        ));
    }
    refuse_before_persist(&handles[0], fixture.proposal(4, peek_lock())).await;
    refuse_before_persist(
        &handles[0],
        bound(
            &fixture,
            &binding,
            4,
            receive(ReceiveMode::ReceiveAndDelete, None),
        ),
    )
    .await;

    let receive_context = b"ordinary receive context";
    let first = replicate(&handles, &first_receive, receive_context).await;
    let second = replicate(&handles, &second_receive, receive_context).await;
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(first_delivery))) =
        &first.outcome
    else {
        panic!("first original must receive a delivery");
    };
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(second_delivery))) =
        &second.outcome
    else {
        panic!("second original must receive a delivery");
    };
    assert_eq!(first_delivery.sequence, SequenceNumber::new(1));
    assert_eq!(first_delivery.message_id, MESSAGE_ID);
    assert_eq!(first_delivery.body, BODY);
    assert_eq!(second_delivery.sequence, SequenceNumber::new(2));
    assert_eq!(second_delivery.message_id, "second-protected-message");
    let first_lock = first_delivery.lock.unwrap();
    let second_lock = second_delivery.lock.unwrap();
    assert_ne!(first_lock.token, second_lock.token);

    drop(finish(tasks, &handles).await);
    let reopened = fixture.open(false).await;
    for (peer, handle) in &reopened {
        assert_eq!(handle.status().applied_ordinal, second.application_ordinal);
        assert_lock(&fixture, peer, first_delivery);
        assert_lock(&fixture, peer, second_delivery);
    }

    let (tasks, handles) = launch(reopened);
    let leader = &handles[0];
    elect(leader).await;
    let settle_first = || complete(first_delivery.sequence, first_lock.token);
    refuse_before_persist(leader, fixture.proposal(6, settle_first())).await;

    let other = EntityPath::new("another-queue").unwrap();
    let other_command = |time, kind| {
        Command::new(
            namespace.clone(),
            other.clone(),
            Timestamp::from_millis(time),
            kind,
        )
    };
    authority.apply(&other_command(2, create.clone())).unwrap();
    let wrong_binding = authority.bind_entity(namespace, &other).unwrap();
    let wrong_target = DurableProposal::bound(BoundCommand::new(
        wrong_binding,
        other_command(6, settle_first()),
    ))
    .unwrap()
    .encode()
    .unwrap();
    refuse_before_persist(leader, wrong_target).await;

    // The protected profile stays at generation one. Obtain a canonical
    // binding for the same name in a different incarnation.
    authority
        .apply_bound(&BoundCommand::new(
            binding.clone(),
            fixture.command(3, CommandKind::BeginEntityRetirement),
        ))
        .unwrap();
    assert!(matches!(
        authority.apply(&fixture.command(
            4,
            CommandKind::ContinueEntityRetirement {
                generation: binding.generation()
            },
        )),
        Ok(CommandOutcome::EntityRetirementProgress { complete: true, .. })
    ));
    authority.apply(&fixture.command(5, create)).unwrap();
    let other_generation = authority.bind_entity(namespace, entity).unwrap();
    assert_eq!(other_generation.generation(), 2);
    refuse_before_persist(
        leader,
        bound(&fixture, &other_generation, 6, settle_first()),
    )
    .await;

    let complete_original = bound(&fixture, &binding, 6, settle_first());
    let complete_context = b"ordinary complete context";
    let completed = replicate(&handles, &complete_original, complete_context).await;
    assert_eq!(
        completed.application_ordinal,
        second.application_ordinal + 1
    );
    assert_eq!(
        completed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    let stale_original = bound(
        &fixture,
        &binding,
        7,
        complete(second_delivery.sequence, first_lock.token),
    );
    let stale_context = b"stale token context";
    let stale = replicate(&handles, &stale_original, stale_context).await;
    assert_eq!(stale.application_ordinal, completed.application_ordinal + 1);
    assert_eq!(
        stale.outcome,
        IndexedApplyOutcome::Refused(BrokerError::LockTokenMismatch {
            sequence: second_delivery.sequence,
        })
    );
    drop(finish(tasks, &handles).await);

    for (mut peer, handle) in fixture.open(false).await {
        let hub = &peer.0.hub;
        let view = hub.readonly();
        let store = ConsensusStore::open(
            hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        for (result, original, context) in [
            (&first, first_receive.as_slice(), receive_context.as_slice()),
            (
                &second,
                second_receive.as_slice(),
                receive_context.as_slice(),
            ),
            (
                &completed,
                complete_original.as_slice(),
                complete_context.as_slice(),
            ),
            (&stale, stale_original.as_slice(), stale_context.as_slice()),
        ] {
            assert_original(&peer, &store, result, original, context);
        }
        assert_eq!(store.hard_state().unwrap().commit, stale.raft_index);
        assert_eq!(
            Journal::open(view.clone())
                .unwrap()
                .committed_index()
                .unwrap(),
            stale.application_ordinal
        );
        assert_eq!(handle.status().applied_ordinal, stale.application_ordinal);
        IndexedWriter::open(view.clone())
            .unwrap()
            .verify_latest_applied(&DurableProposal::decode(&stale_original).unwrap())
            .unwrap();
        assert_eq!(
            view.get(&keys::lock(
                namespace,
                entity,
                first_lock.locked_until,
                first_delivery.sequence
            ))
            .unwrap(),
            None
        );
        assert_eq!(
            StateMachine::new(view)
                .message(namespace, entity, first_delivery.sequence)
                .unwrap(),
            None
        );
        assert_lock(&fixture, &peer, second_delivery);
        peer.finish().await;
    }
}

#[tokio::test]
async fn ordinary_delivery_profile_refuses_session_scope_before_proposal() {
    let fixture = Fixture::new();
    let namespace = fixture.identity.namespace();
    let entity = &fixture.entity;
    let create = fixture.create();
    let authority = StateMachine::new(MemoryStore::default());
    authority
        .apply(DurableProposal::decode(&create).unwrap().command())
        .unwrap();
    let binding = authority.bind_entity(namespace, entity).unwrap();
    let session = SessionId::new(SESSION).unwrap();

    let (tasks, handles) = launch(fixture.open(true).await);
    let leader = &handles[0];
    elect(leader).await;
    replicate(&handles, &create, b"").await;
    let sent = replicate(
        &handles,
        &fixture.proposal(2, send(MESSAGE_ID, Some(session.clone()))),
        b"",
    )
    .await;
    let IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) = sent.outcome else {
        panic!("session message must be sent");
    };
    let accepted = replicate(
        &handles,
        &bound(
            &fixture,
            &binding,
            3,
            CommandKind::AcceptSession {
                session_id: Some(session.clone()),
                lock_duration_millis: Some(60_000),
            },
        ),
        b"",
    )
    .await;
    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(hold))) =
        accepted.outcome
    else {
        panic!("the named session must be held");
    };
    let bare_complete = || complete(sequence, LockToken::new(1));
    refuse_before_persist(leader, fixture.proposal(4, bare_complete())).await;
    for operation in [
        receive(ReceiveMode::PeekLock, None),
        receive(ReceiveMode::PeekLock, Some(hold.hold())),
        bare_complete(),
        CommandKind::SessionDelivery(SessionDelivery::new(hold.hold(), bare_complete()).unwrap()),
    ] {
        refuse_before_persist(leader, bound(&fixture, &binding, 4, operation)).await;
    }
    drop(finish(tasks, &handles).await);

    for (mut peer, handle) in fixture.open(false).await {
        assert_eq!(handle.driver_status().observed_last, accepted.raft_index);
        assert_eq!(
            handle.status().applied_ordinal,
            accepted.application_ordinal
        );
        let view = peer.0.hub.readonly();
        assert_eq!(
            view.get(&keys::session_ready(namespace, entity, &session, sequence))
                .unwrap()
                .as_deref(),
            Some(&[][..])
        );
        let machine = StateMachine::new(view);
        let record = machine
            .message(namespace, entity, sequence)
            .unwrap()
            .unwrap();
        assert_eq!(record.state, MessageState::Ready);
        assert_eq!(record.delivery_count, 0);
        assert_eq!(
            machine
                .session(namespace, entity, &session)
                .unwrap()
                .unwrap()
                .lock,
            Some(hold.lock)
        );
        peer.finish().await;
    }
}
