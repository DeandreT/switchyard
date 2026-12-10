use cluster::{CommittedReplay, Journal};
use domain::{
    BrokerError, CommandOutcome, DurableProposal, ForwardingCompletionRejectionKind,
    ForwardingOutboxOperation, ForwardingOutboxPayload, ForwardingOutboxProposal, ForwardingPlan,
    ForwardingSourceMutation, IndexedApplyOutcome, MessageContent, MessageRecord, ReceiveMode,
    TransactionPlacement, keys,
};
use storage::{ConsensusBackend, FjallStore};

use super::*;

#[tokio::test(flavor = "current_thread")]
async fn primary_reopens_source_outbox_and_releases_only_the_acknowledged_charge() {
    let ns = tenant();
    let mut source = Graph::new("outbox-source", ns.clone(), true).await;
    let mut destination = Graph::new("outbox-destination", ns.clone(), true).await;
    source.elect(0).await;
    destination.elect(0).await;
    let source_router = source.router(2);
    let destination_router = destination.router(2);
    let from = path("source");
    let to = path("destination");
    for (router, entity) in [(&source_router, &from), (&destination_router, &to)] {
        router
            .propose(
                &ns,
                entity.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        requires_duplicate_detection: true,
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
    }

    let placement = ForwardingClusterPlacement::new(
        FixedPlacement::from_router(&source_router),
        FixedPlacement::from_router(&destination_router),
    )
    .unwrap();
    let source_capture = placement
        .capture_source(
            &source_router,
            &ns,
            &from,
            ForwardingSourceRole::Queue,
            deadline(),
        )
        .await
        .unwrap();
    let destination_capture = placement
        .capture_destination(
            &destination_router,
            &ns,
            &to,
            ForwardingDestinationRole::Queue,
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        placement.plan(
            &source_capture,
            &destination_capture,
            ForwardingAtomicityRequirement::AtomicCommit,
            deadline()
        ),
        Err(ForwardingClusterError::Placement(
            ForwardingPlacementError::CrossPlacementAtomicityUnsupported
        ))
    ));
    let route = placement
        .plan(
            &source_capture,
            &destination_capture,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            deadline(),
        )
        .unwrap();
    let plan = route.plan();
    let authority = plan.source().authority().clone();
    let first = clean_amqp_message("first", b"retain my bytes");
    let second = clean_amqp_message("second", b"still pending");
    let limit = (first.len() + second.len()) as u64;

    let submit = |router: PrimaryRouter, bytes: Vec<u8>| {
        let operation = ForwardingOutboxOperation::commit_source(
            plan,
            ForwardingSourceMutation::SendAmqp { bytes },
            0,
            Some(limit),
            route.destination_observation().observed_term(),
        );
        async move {
            router
                .propose_forwarding_outbox(operation, deadline())
                .await
                .unwrap()
        }
    };
    for (i, bytes) in [&first, &second].into_iter().enumerate() {
        let applied = submit(source_router.clone(), bytes.clone()).await;
        let sequence = SequenceNumber::new(i as u64 + 1);
        assert_eq!(
            applied.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::ForwardingSourceCommitted {
                source_sequence: sequence,
                obligation_sequence: sequence,
                charged_bytes: bytes.len() as u64,
                committed_bytes: if i == 0 { first.len() as u64 } else { limit },
                active_obligations: sequence.as_u64(),
                hop_count: 1,
            })
        );
    }
    let refused_bytes = clean_amqp_message("refused", b"no headroom");
    let refusal = submit(source_router.clone(), refused_bytes.clone()).await;
    assert_eq!(
        refusal.outcome,
        IndexedApplyOutcome::Refused(BrokerError::ForwardingOutboxQuotaExceeded {
            committed: limit + refused_bytes.len() as u64,
            limit,
        })
    );
    wait_for("every voter applied the refusal", || {
        source
            .replicas
            .iter()
            .all(|replica| replica.status().applied_ordinal >= refusal.application_ordinal)
    })
    .await;
    source.reopen_in_place().await;
    source.elect(0).await;
    let reopened = source.router(3);
    let one = SequenceNumber::new(1);
    let two = SequenceNumber::new(2);

    // The destination effect here is one real, separately committed send.
    // Delivery deduplication and authenticating the reply across groups are #515.
    let destination_authority = plan.destination().authority().clone();
    let committed = destination_router
        .propose_bound(
            destination_authority.binding().clone(),
            CommandKind::SendContent {
                content: MessageContent::AmqpTextIds(first.clone()),
            },
            deadline(),
        )
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) = committed.outcome else {
        panic!("destination send did not commit: {:?}", committed.outcome);
    };
    let evidence = DestinationCommitProof {
        term: committed.term,
        commit_index: committed.raft_index,
        effect: DestinationCommitEffect::QueueEnqueued { sequence },
    };
    let matching = DestinationDeliveryOutcome::acknowledged(
        DestinationAcknowledgement::first_commit(
            plan.operation_id(one).unwrap(),
            destination_authority.clone(),
            evidence,
            first.len() as u64,
        )
        .unwrap(),
    );
    let complete = |sequence, outcome: &DestinationDeliveryOutcome| {
        let operation =
            ForwardingOutboxOperation::complete_obligation(authority.clone(), sequence, outcome)
                .unwrap();
        let router = reopened.clone();
        async move {
            router
                .propose_forwarding_outbox(operation, deadline())
                .await
                .unwrap()
        }
    };
    for (outcome, kind) in [
        (
            DestinationDeliveryOutcome::MissingAcknowledgement,
            ForwardingCompletionRejectionKind::MissingAcknowledgement,
        ),
        (
            DestinationDeliveryOutcome::Ambiguous,
            ForwardingCompletionRejectionKind::AmbiguousOutcome,
        ),
        (
            DestinationDeliveryOutcome::TerminalRefusal(
                domain::DestinationTerminalRefusal::StaleDestinationAuthority,
            ),
            ForwardingCompletionRejectionKind::TerminalRefusalRequiresDisposition,
        ),
    ] {
        assert_eq!(
            complete(one, &outcome).await.outcome,
            IndexedApplyOutcome::Refused(BrokerError::ForwardingCompletionRejected { kind })
        );
    }
    assert_eq!(
        complete(two, &matching).await.outcome,
        IndexedApplyOutcome::Refused(BrokerError::ForwardingCompletionRejected {
            kind: ForwardingCompletionRejectionKind::OperationIdMismatch,
        })
    );
    let stale_destination = destination_authority
        .placement()
        .bind_authority(stale_local_queue_binding(&ns, &to))
        .unwrap();
    let mismatched = DestinationDeliveryOutcome::acknowledged(
        DestinationAcknowledgement::first_commit(
            plan.operation_id(one).unwrap(),
            stale_destination,
            evidence,
            first.len() as u64,
        )
        .unwrap(),
    );
    assert_eq!(
        complete(one, &mismatched).await.outcome,
        IndexedApplyOutcome::Refused(BrokerError::ForwardingCompletionRejected {
            kind: ForwardingCompletionRejectionKind::DestinationAuthorityMismatch,
        })
    );
    assert_eq!(
        complete(one, &matching).await.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::ForwardingObligationCompleted {
            obligation_sequence: one,
            released_bytes: first.len() as u64,
            remaining_committed_bytes: second.len() as u64,
            remaining_obligations: 1,
            destination_status: DestinationDeliveryStatus::FirstCommit,
        })
    );
    assert_eq!(
        complete(one, &matching).await.outcome,
        IndexedApplyOutcome::Refused(BrokerError::ForwardingObligationNotPending { sequence: one })
    );
    // The exact refused message can now commit without a duplicate hit or
    // skipped source or obligation sequence.
    let retried = submit(reopened, refused_bytes.clone()).await;
    let three = SequenceNumber::new(3);
    assert!(
        matches!(retried.outcome, IndexedApplyOutcome::Applied(CommandOutcome::ForwardingSourceCommitted {
        source_sequence, obligation_sequence, ..
    }) if source_sequence == three && obligation_sequence == three)
    );
    wait_for("every voter applied the final outbox commit", || {
        source
            .replicas
            .iter()
            .all(|replica| replica.status().applied_ordinal >= retried.application_ordinal)
    })
    .await;
    source.finish().await;
    destination.finish().await;
    for i in 0..3 {
        let store =
            ConsensusFjallStore::reopen(source._directory.path().join(format!("store-{i}")))
                .unwrap();
        assert!(
            store
                .get(&keys::forwarding_outbox_record(
                    &ns,
                    &from,
                    authority.generation(),
                    one
                ))
                .unwrap()
                .is_none()
        );
        let pending = store
            .scan_from(
                &keys::forwarding_outbox_record_prefix(&ns, &from, authority.generation()),
                &[],
                4,
            )
            .unwrap();
        let sequences: Vec<_> = pending
            .iter()
            .map(|(key, _)| keys::forwarding_outbox_record_parts(key).unwrap().3)
            .collect();
        assert_eq!(sequences, [two, three]);
    }
}

#[test]
fn uncommitted_source_settlement_leaves_the_lock_and_quota_untouched_on_disk() {
    const LOCKED_INDEX: u64 = 6;
    const FORWARD_INDEX: u64 = LOCKED_INDEX + 1;
    let directory = tempfile::tempdir().unwrap();
    let ns = tenant();
    let from = path("source");
    let to = path("destination");
    let placement = TransactionPlacement::new(ns.clone(), [41; 32]);
    let store = FjallStore::open(directory.path()).unwrap();
    let mut journal = Journal::open(store.clone()).unwrap();
    let append_command = |journal: &mut Journal<FjallStore>, index, entity, kind| {
        let proposal = DurableProposal::unbound(Command::new(
            ns.clone(),
            entity,
            Timestamp::from_millis(index),
            kind,
        ));
        journal.append(index, &proposal.encode().unwrap()).unwrap();
    };
    append_command(
        &mut journal,
        1,
        from.clone(),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    );
    append_command(
        &mut journal,
        2,
        to.clone(),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    );
    append_command(
        &mut journal,
        3,
        from.clone(),
        CommandKind::SendContent {
            content: MessageContent::AmqpTextIds(clean_amqp_message("locked", b"payload")),
        },
    );
    append_command(
        &mut journal,
        4,
        from.clone(),
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: None,
        },
    );
    let sequence = SequenceNumber::new(1);
    let overlay = domain::OverlayProperty {
        name: "color".into(),
        value: b"\xa1\x04blue".to_vec(),
    };
    append_command(
        &mut journal,
        5,
        from.clone(),
        CommandKind::AbandonWithPatch {
            sequence,
            lock_token: domain::LockToken::new(1),
            patch: vec![overlay.clone()],
        },
    );
    append_command(
        &mut journal,
        LOCKED_INDEX,
        from.clone(),
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: None,
        },
    );
    journal.commit(LOCKED_INDEX).unwrap();
    let mut replay = CommittedReplay::open(store.clone()).unwrap();
    replay.replay_batch(LOCKED_INDEX as usize).unwrap();
    drop(replay);
    let machine = StateMachine::new(store.clone());
    let bind = |path| {
        placement
            .bind_authority(machine.bind_entity(&ns, path).unwrap())
            .unwrap()
    };
    let authority = bind(&from);
    let plan = ForwardingPlan::from_resolved(
        machine
            .resolve_forwarding_source(&placement, &authority, ForwardingSourceRole::Queue)
            .unwrap(),
        machine
            .resolve_forwarding_destination(
                &placement,
                &bind(&to),
                ForwardingDestinationRole::Queue,
            )
            .unwrap(),
        ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
    )
    .unwrap();
    let original = machine.message(&ns, &from, sequence).unwrap().unwrap();
    assert_eq!(original.envelope.as_ref().unwrap().overlay(), &[overlay]);
    let domain::MessageState::Locked { token, .. } = original.state else {
        panic!("expected locked original")
    };
    let mutation = ForwardingSourceMutation::CompleteLocked {
        sequence,
        lock_token: token,
    };
    let proposal = ForwardingOutboxProposal::new(
        ForwardingOutboxOperation::commit_source(&plan, mutation, 0, None, 1),
        Timestamp::from_millis(FORWARD_INDEX),
    );
    let encoded = proposal.encode().unwrap();
    assert!(matches!(
        DurableProposal::decode(&encoded),
        Err(domain::DurableProposalError::UnsupportedVersion(18))
    ));
    assert_eq!(
        ForwardingOutboxProposal::decode(&encoded).unwrap(),
        proposal
    );
    journal.append(FORWARD_INDEX, &encoded).unwrap();
    drop(journal);
    drop(machine);
    drop(store);

    let store = FjallStore::open(directory.path()).unwrap();
    let mut replay = CommittedReplay::open(store.clone()).unwrap();
    assert_eq!(replay.replay_batch(4).unwrap().processed, 0);
    drop(replay);
    let machine = StateMachine::new(store.clone());
    assert_eq!(
        machine.message(&ns, &from, sequence).unwrap(),
        Some(original.clone())
    );
    assert_eq!(
        machine.last_applied_time().unwrap(),
        Timestamp::from_millis(LOCKED_INDEX)
    );
    assert_eq!(machine.forwarding_outbox_ledger(&authority).unwrap(), None);
    assert!(
        machine
            .pending_forwarding_outbox(&authority, None, 8)
            .unwrap()
            .is_empty()
    );

    let mut journal = Journal::open(store.clone()).unwrap();
    journal.commit(FORWARD_INDEX).unwrap();
    let mut replay = CommittedReplay::open(store.clone()).unwrap();
    assert_eq!(replay.replay_batch(4).unwrap().processed, 1);
    drop(replay);
    drop(journal);
    drop(machine);
    drop(store);

    let store = FjallStore::open(directory.path()).unwrap();
    assert_eq!(
        CommittedReplay::open(store.clone())
            .unwrap()
            .applied_index()
            .unwrap(),
        FORWARD_INDEX
    );
    let machine = StateMachine::new(store.clone());
    let entry = machine
        .forwarding_outbox_entry(&authority, sequence)
        .unwrap()
        .unwrap();
    let ForwardingOutboxPayload::StoredMessage(payload) = entry.payload() else {
        panic!("expected full stored message")
    };
    assert_eq!(MessageRecord::decode(payload).unwrap(), original);
    assert_eq!(entry.charged_bytes(), payload.len() as u64);
    let ledger = machine
        .forwarding_outbox_ledger(&authority)
        .unwrap()
        .unwrap();
    assert_eq!(
        (ledger.active_obligations, ledger.committed_bytes),
        (1, entry.charged_bytes())
    );
    assert_eq!(machine.message(&ns, &from, sequence).unwrap(), None);
    assert_eq!(
        machine.last_applied_time().unwrap(),
        Timestamp::from_millis(FORWARD_INDEX)
    );

    // A structurally valid checkpoint and ledger cannot conceal lost custody.
    drop(machine);
    store
        .apply(WriteBatch::default().delete(keys::forwarding_outbox_record(
            &ns,
            &from,
            authority.generation(),
            sequence,
        )))
        .unwrap();
    drop(store);
    assert!(matches!(
        CommittedReplay::open(FjallStore::open(directory.path()).unwrap()),
        Err(cluster::ReplayError::Indexed(
            domain::IndexedApplyError::Domain(BrokerError::ForwardingOutboxCorrupt)
        ))
    ));
}
