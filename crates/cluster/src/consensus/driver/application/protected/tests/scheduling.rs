use super::*;
use domain::{BrokerError, MessageState, QueueCapacity, ReceiveMode, StateMachine};
use storage::MemoryStore;

const DUE: u64 = 30;
const SURVIVOR: &str = "retained-scheduled-survivor";

fn scheduled_send(message_id: &str, ttl: Option<u64>) -> CommandKind {
    CommandKind::Send {
        message_id: message_id.into(),
        body: BODY.to_vec(),
        time_to_live_millis: ttl,
        session_id: None,
        scheduled_enqueue_at: Some(Timestamp::from_millis(DUE)),
        envelope: None,
    }
}

fn sent_sequence(result: &ApplicationResult) -> SequenceNumber {
    let IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) = result.outcome else {
        panic!("expected a scheduled Send result: {:?}", result.outcome);
    };
    sequence
}

fn assert_applied_frontier<S: StateStore>(view: S, ordinal: u64) {
    let journal = Journal::open(view.clone()).unwrap();
    assert_eq!(journal.last_appended_index().unwrap(), ordinal);
    assert_eq!(journal.committed_index().unwrap(), ordinal);
    assert_eq!(
        IndexedWriter::open(view).unwrap().applied_index().unwrap(),
        ordinal
    );
}

// Install the authoritative committed suffix from the two-voter quorum into
// the stopped third voter at the F2 persistence boundary. No F0, F1, domain
// or Clock writes are made here: the next real group open must project it.
fn persist_quorum_commit_on_stopped_follower(
    fixture: &Fixture,
    early: &ApplicationResult,
    due: &ApplicationResult,
    original: &[u8],
    context: &[u8],
) {
    let open = |i: usize| {
        Prepared::open(
            &fixture.identity,
            &fixture.entity,
            fixture.identity.voters()[i].id,
            fixture.store(i, fixture.index.clone()).into(),
            &options(),
            ApplicationLimits::default(),
            false,
        )
        .unwrap()
    };
    let leader = open(0);
    let follower = open(2);
    let committed = leader.validated.store();
    assert_eq!(committed.hard_state().unwrap().commit, due.raft_index);
    let (mut store, hub, applied, _) = follower.validated.consume();
    assert_eq!(applied, early.raft_index);
    assert_eq!(store.last_index().unwrap(), early.raft_index);
    let from = store.last_index().unwrap() + 1;
    let suffix = committed.read_entries(from, 2).unwrap();
    let [election, activation] = suffix.as_slice() else {
        panic!("expected the election and due original");
    };
    assert!(election.data.is_empty());
    assert_eq!(activation.index, due.raft_index);
    assert_eq!(activation.data.as_ref(), original);
    assert_eq!(activation.context.as_ref(), context);

    let mut hard_state = store.hard_state().unwrap().clone();
    hard_state.term = due.term;
    hard_state.vote = 0;
    hard_state.commit = due.raft_index;
    let StoreWrapping::Fixed {
        version,
        operations,
    } = follower.wrapping
    else {
        panic!("expected fixed store");
    };
    follower
        .physical
        .lock()
        .unwrap()
        .start_epoch_with_provider(version, operations)
        .unwrap();
    store.persist(&suffix, Some(&hard_state)).unwrap();
    assert_eq!(store.hard_state().unwrap().commit, due.raft_index);
    assert_eq!(
        store.read_entries(due.raft_index, 1).unwrap(),
        vec![activation.clone()]
    );
    assert_applied_frontier(hub.readonly(), early.application_ordinal);
    assert_eq!(
        StateMachine::new(hub.readonly())
            .last_applied_time()
            .unwrap(),
        Timestamp::from_millis(4)
    );
}

#[tokio::test]
async fn protected_scheduling_recovers_one_activation_and_settles_the_delivery() {
    let fixture = Fixture::new();
    let namespace = fixture.identity.namespace();
    let entity = &fixture.entity;
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let catalog = StateMachine::new(MemoryStore::default());
    catalog.apply(&fixture.command(1, create.clone())).unwrap();
    let binding = catalog.bind_entity(namespace, entity).unwrap();
    let proposal = |time, kind| bound(&fixture, &binding, time, kind);
    let receive = || CommandKind::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: None,
        session: None,
    };
    let context = b"independent schedule context\0";
    let cancelled_send = proposal(2, scheduled_send("cancelled-before-due", None));
    let pending_send = proposal(3, scheduled_send(SURVIVOR, None));

    let (tasks, handles) = launch(fixture.open(true).await);
    let leader = &handles[0];
    elect(leader).await;
    refuse_before_persist(leader, pending_send.clone()).await;
    replicate(&handles, &fixture.proposal(1, create), b"").await;
    refuse_before_persist(leader, fixture.proposal(2, scheduled_send(SURVIVOR, None))).await;
    refuse_before_persist(leader, proposal(2, scheduled_send(SURVIVOR, Some(1_000)))).await;
    refuse_before_persist(leader, fixture.proposal(2, CommandKind::ActivateScheduled)).await;
    let dlq = entity.dead_letter_queue().unwrap();
    let shadow = catalog.bind_entity(namespace, &dlq).unwrap();
    let wrong_target = DurableProposal::bound(BoundCommand::new(
        shadow,
        Command::new(
            namespace.clone(),
            dlq,
            Timestamp::from_millis(2),
            CommandKind::ActivateScheduled,
        ),
    ))
    .unwrap()
    .encode()
    .unwrap();
    refuse_before_persist(leader, wrong_target).await;
    let cancelled = replicate(&handles, &cancelled_send, context).await;
    let pending = replicate(&handles, &pending_send, context).await;
    let cancelled_sequence = sent_sequence(&cancelled);
    let placeholder = sent_sequence(&pending);
    assert_eq!(cancelled_sequence, SequenceNumber::new(1));
    assert_eq!(placeholder, SequenceNumber::new(2));
    let cancel = proposal(
        4,
        CommandKind::CancelScheduled {
            sequences: vec![cancelled_sequence],
        },
    );
    let cancellation = replicate(&handles, &cancel, context).await;
    assert_eq!(
        cancellation.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::ScheduledCancelled { cancelled: 1 })
    );
    refuse_before_persist(
        leader,
        fixture.proposal(
            5,
            CommandKind::CancelScheduled {
                sequences: vec![placeholder],
            },
        ),
    )
    .await;
    // A stale sequence after a valid one must leave the valid placeholder intact.
    let stale_cancel = proposal(
        5,
        CommandKind::CancelScheduled {
            sequences: vec![placeholder, cancelled_sequence],
        },
    );
    let stale = replicate(&handles, &stale_cancel, context).await;
    assert_eq!(
        stale.application_ordinal,
        cancellation.application_ordinal + 1
    );
    assert_eq!(
        stale.outcome,
        IndexedApplyOutcome::Refused(BrokerError::MessageNotFound {
            sequence: cancelled_sequence
        })
    );
    drop(finish(tasks, &handles).await);

    let reopened = fixture.open(false).await;
    let scheduled_key =
        keys::scheduled(namespace, entity, Timestamp::from_millis(DUE), placeholder);
    let assert_pending = |peer: &ProtectedRaftPeer| {
        let view = peer.0.hub.readonly();
        assert_eq!(
            view.scan_prefix(&keys::scheduled_prefix(namespace, entity), 2)
                .unwrap(),
            vec![(scheduled_key.clone(), Vec::new())]
        );
        assert!(
            view.scan_prefix(&keys::ready_prefix(namespace, entity), 1)
                .unwrap()
                .is_empty()
        );
        let machine = StateMachine::new(view);
        assert_eq!(
            machine.last_applied_time().unwrap(),
            Timestamp::from_millis(4)
        );
        assert!(
            machine
                .message(namespace, entity, cancelled_sequence)
                .unwrap()
                .is_none()
        );
        let record = machine
            .message(namespace, entity, placeholder)
            .unwrap()
            .unwrap();
        assert_eq!(record.state, MessageState::Scheduled);
        assert_eq!(record.message_id, SURVIVOR);
    };
    for (peer, handle) in &reopened {
        assert_eq!(handle.status().applied_ordinal, stale.application_ordinal);
        assert_pending(peer);
    }

    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    let early_original = proposal(DUE - 1, CommandKind::ActivateScheduled);
    let early = replicate(&handles, &early_original, context).await;
    let no_activation = IndexedApplyOutcome::Applied(CommandOutcome::ScheduledActivated {
        activated: 0,
        deliverable_entities: Vec::new(),
    });
    assert_eq!(early.outcome, no_activation);
    drop(finish(tasks, &handles).await);

    let [leader, follower, (mut stopped, _)] = fixture.open(false).await;
    assert_pending(&stopped);
    stopped.finish().await;
    drop(stopped);
    let (tasks, handles) = launch([leader, follower]);
    elect(&handles[0]).await;
    let due_original = proposal(DUE, CommandKind::ActivateScheduled);
    let due_context = b"\xffdue activation\0";
    let due = replicate(&handles, &due_original, due_context).await;
    assert_eq!(
        due.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::ScheduledActivated {
            activated: 1,
            deliverable_entities: vec![entity.clone()],
        })
    );
    assert_eq!(due.application_ordinal, early.application_ordinal + 1);
    drop(finish(tasks, &handles).await);
    persist_quorum_commit_on_stopped_follower(&fixture, &early, &due, &due_original, due_context);

    let active = SequenceNumber::new(3);
    let active_key = keys::ready(namespace, entity, active);
    let reopened = fixture.open(false).await;
    let counter_key = keys::queue_counters(namespace, entity);
    let (leader, _) = &reopened[0];
    let counters = leader.0.hub.readonly().get(&counter_key).unwrap().unwrap();
    for (peer, handle) in &reopened {
        let hub = &peer.0.hub;
        let view = hub.readonly();
        let store = ConsensusStore::open(
            hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        assert_eq!(store.hard_state().unwrap().commit, due.raft_index);
        assert_eq!(handle.status().applied_raft, due.raft_index);
        assert_applied_frontier(view.clone(), due.application_ordinal);
        IndexedWriter::open(view.clone())
            .unwrap()
            .verify_latest_applied(&DurableProposal::decode(&due_original).unwrap())
            .unwrap();
        for (result, original, context) in [
            (&cancelled, cancelled_send.as_slice(), context.as_slice()),
            (&pending, pending_send.as_slice(), context.as_slice()),
            (&cancellation, cancel.as_slice(), context.as_slice()),
            (&stale, stale_cancel.as_slice(), context.as_slice()),
            (&early, early_original.as_slice(), context.as_slice()),
            (&due, due_original.as_slice(), due_context.as_slice()),
        ] {
            assert_original(peer, &store, result, original, context);
        }
        assert_eq!(
            view.scan_prefix(&keys::ready_prefix(namespace, entity), 2)
                .unwrap(),
            vec![(active_key.clone(), Vec::new())]
        );
        assert!(
            view.scan_prefix(&keys::scheduled_prefix(namespace, entity), 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            view.get(&counter_key).unwrap().as_deref(),
            Some(counters.as_slice())
        );
        let machine = StateMachine::new(view);
        assert_eq!(
            machine.last_applied_time().unwrap(),
            Timestamp::from_millis(DUE)
        );
        for sequence in [cancelled_sequence, placeholder] {
            assert!(
                machine
                    .message(namespace, entity, sequence)
                    .unwrap()
                    .is_none()
            );
        }
        let record = machine.message(namespace, entity, active).unwrap().unwrap();
        assert_eq!(record.state, MessageState::Ready);
        assert_eq!(record.message_id, SURVIVOR);
        assert_eq!(record.enqueued_at, Timestamp::from_millis(DUE));
        assert_eq!(record.expires_at, None);
    }

    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    // A new scan after recovery cannot activate the same placeholder again.
    let again = replicate(
        &handles,
        &proposal(DUE + 1, CommandKind::ActivateScheduled),
        b"",
    )
    .await;
    assert_eq!(again.outcome, no_activation);
    let received = replicate(&handles, &proposal(DUE + 2, receive()), b"").await;
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = received.outcome
    else {
        panic!("the activated message must reach the real receiver");
    };
    assert_eq!(delivery.sequence, active);
    assert_eq!(delivery.message_id, SURVIVOR);
    assert_eq!(delivery.body, BODY);
    let lock = delivery.lock.unwrap();
    let lock_key = keys::lock(namespace, entity, lock.locked_until, active);
    drop(finish(tasks, &handles).await);

    let locked = fixture.open(false).await;
    for (peer, _) in &locked {
        let view = peer.0.hub.readonly();
        assert_eq!(view.get(&lock_key).unwrap().as_deref(), Some(&[][..]));
        let record = StateMachine::new(view)
            .message(namespace, entity, active)
            .unwrap()
            .unwrap();
        assert!(
            matches!(record.state, MessageState::Locked { token, locked_until, .. }
            if token == lock.token && locked_until == lock.locked_until)
        );
    }
    let (tasks, handles) = launch(locked);
    elect(&handles[0]).await;
    let completed = replicate(
        &handles,
        &proposal(
            DUE + 3,
            CommandKind::Complete {
                sequence: active,
                lock_token: lock.token,
            },
        ),
        b"",
    )
    .await;
    assert_eq!(
        completed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    let empty = replicate(&handles, &proposal(DUE + 4, receive()), b"").await;
    assert_eq!(
        empty.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Received(None))
    );
    drop(finish(tasks, &handles).await);

    for (mut peer, handle) in fixture.open(false).await {
        let view = peer.0.hub.readonly();
        assert_eq!(handle.status().applied_ordinal, empty.application_ordinal);
        assert_applied_frontier(view.clone(), empty.application_ordinal);
        assert_eq!(view.get(&lock_key).unwrap(), None);
        assert!(
            view.scan_prefix(&keys::message_prefix(namespace, entity), 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            StateMachine::new(view).last_applied_time().unwrap(),
            Timestamp::from_millis(DUE + 3)
        );
        peer.finish().await;
    }
}

#[tokio::test]
async fn protected_scheduling_refuses_unsupported_queue_profiles_before_proposal() {
    for config in [
        QueueConfig {
            requires_session: true,
            ..QueueConfig::default()
        },
        QueueConfig {
            requires_duplicate_detection: true,
            ..QueueConfig::default()
        },
        QueueConfig {
            default_time_to_live_millis: Some(1_000),
            ..QueueConfig::default()
        },
        QueueConfig {
            capacity: QueueCapacity::Finite {
                max_size_bytes: domain::MAX_QUEUE_CAPACITY_BYTES,
            },
            ..QueueConfig::default()
        },
    ] {
        let fixture = Fixture::new();
        let create = CommandKind::CreateQueue { config };
        let (tasks, handles) = launch(fixture.open(true).await);
        let leader = &handles[0];
        elect(leader).await;
        if config.capacity.is_finite() {
            refuse_before_persist(leader, fixture.proposal(1, create)).await;
        } else {
            let catalog = StateMachine::new(MemoryStore::default());
            catalog.apply(&fixture.command(1, create.clone())).unwrap();
            let binding = catalog
                .bind_entity(fixture.identity.namespace(), &fixture.entity)
                .unwrap();
            replicate(&handles, &fixture.proposal(1, create), b"").await;
            for kind in [
                scheduled_send(SURVIVOR, None),
                CommandKind::CancelScheduled {
                    sequences: vec![SequenceNumber::new(1)],
                },
                CommandKind::ActivateScheduled,
            ] {
                refuse_before_persist(leader, bound(&fixture, &binding, 2, kind)).await;
            }
        }
        drop(finish(tasks, &handles).await);
    }
}
