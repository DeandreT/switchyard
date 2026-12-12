use cluster::consensus::{
    ForwardingAttemptOutcome as Attempt, ForwardingDeliveryWorker, QuorumForwardingPlan,
    driver::primary::{ReadQuery, ReadValue},
};
use domain::{
    BrokerError, CommandOutcome, ForwardingDestinationQuota, ForwardingOutboxLedger,
    ForwardingSourceMutation, IndexedApplyOutcome, PlacementBoundAuthority, TransactionPlacement,
};

use super::*;

#[cfg(unix)]
#[path = "process_crash.rs"]
mod process_crash;

async fn create_queue(router: &PrimaryRouter, entity: &EntityPath, duplicate_detection: bool) {
    let result = router
        .propose(
            router.namespace(),
            entity.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_duplicate_detection: duplicate_detection,
                    ..QueueConfig::default()
                },
            },
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        result.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    ));
}

async fn route(
    source: &PrimaryRouter,
    from: &EntityPath,
    destination: &PrimaryRouter,
    to: &EntityPath,
    role: ForwardingDestinationRole,
) -> QuorumForwardingPlan {
    let placement = ForwardingClusterPlacement::new(
        FixedPlacement::from_router(source),
        FixedPlacement::from_router(destination),
    )
    .unwrap();
    let deadline = deadline();
    let retained_source = placement
        .capture_source(
            source,
            source.namespace(),
            from,
            ForwardingSourceRole::Queue,
            deadline,
        )
        .await
        .unwrap();
    let retained_destination = placement
        .capture_destination(destination, destination.namespace(), to, role, deadline)
        .await
        .unwrap();
    placement
        .plan(
            &retained_source,
            &retained_destination,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            deadline,
        )
        .unwrap()
}

async fn configure(
    router: &PrimaryRouter,
    destination: &PlacementBoundAuthority,
    sources: &[TransactionPlacement],
    limit_bytes: u64,
) {
    assert_eq!(
        router
            .configure_forwarding_destination(destination.clone(), sources, limit_bytes, deadline())
            .await
            .unwrap()
            .outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::ForwardingDestinationConfigured),
    );
}

async fn source_commit(
    router: &PrimaryRouter,
    route: &QuorumForwardingPlan,
    mutation: ForwardingSourceMutation,
) -> (SequenceNumber, u64) {
    let result = router
        .commit_forwarding_source(route, mutation, 0, None, deadline())
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::ForwardingSourceCommitted {
        obligation_sequence,
        charged_bytes,
        ..
    }) = result.outcome
    else {
        panic!("source commit refused: {:?}", result.outcome)
    };
    (obligation_sequence, charged_bytes)
}

async fn source_ledger(
    router: &PrimaryRouter,
    authority: &PlacementBoundAuthority,
) -> ForwardingOutboxLedger {
    let found = router
        .read(
            router.namespace(),
            ReadQuery::ForwardingSourceLedger(Box::new(authority.clone())),
            deadline(),
        )
        .await
        .unwrap();
    let ReadValue::ForwardingSourceLedger(Some(ledger)) = found.value else {
        panic!("missing source ledger")
    };
    ledger
}

async fn destination_quota(
    router: &PrimaryRouter,
    authority: &PlacementBoundAuthority,
) -> ForwardingDestinationQuota {
    let found = router
        .read(
            router.namespace(),
            ReadQuery::ForwardingDestinationQuota(Box::new(authority.clone())),
            deadline(),
        )
        .await
        .unwrap();
    let ReadValue::ForwardingDestinationQuota(Some(ledger)) = found.value else {
        panic!("missing destination quota")
    };
    ledger
}

async fn ready(router: &PrimaryRouter, entity: &EntityPath) -> Vec<SequenceNumber> {
    let found = router
        .read(
            router.namespace(),
            ReadQuery::ReadySequences {
                entity: entity.clone(),
                limit: 8,
            },
            deadline(),
        )
        .await
        .unwrap();
    let ReadValue::ReadySequences(sequences) = found.value else {
        panic!("expected ready sequences")
    };
    sequences
}

async fn clock(router: &PrimaryRouter) -> Timestamp {
    let found = router
        .read(router.namespace(), ReadQuery::LastAppliedTime, deadline())
        .await
        .unwrap();
    let ReadValue::LastAppliedTime(time) = found.value else {
        panic!("expected clock")
    };
    time
}

#[tokio::test(flavor = "current_thread")]
async fn namespace_leases_cover_source_custody_and_destination_effect() {
    use cluster::consensus::driver::primary::NamespaceLeases;
    use domain::admission::Lease;
    let mut source = Graph::new("source-escrow", tenant(), true).await;
    let mut destination = Graph::new("destination-escrow", tenant(), true).await;
    source.elect(0).await;
    destination.elect(0).await;
    let src = source.router(2);
    let dst = destination.router(3);
    let escrow = NamespaceLeases::provision_rated(
        &[src.clone(), dst.clone()],
        3,
        domain::admission::NamespaceRate {
            originals: 2,
            window_millis: 2000,
        },
        deadline(),
    )
    .await
    .unwrap();
    let lease = Lease {
        epoch: 1,
        slots: 1,
        expires: Timestamp::from_millis(10_000),
    };
    let from = path("from");
    let to = path("to");
    create_queue(&src, &from, false).await;
    create_queue(&dst, &to, false).await;
    let route = route(&src, &from, &dst, &to, ForwardingDestinationRole::Queue).await;
    let owner = route.plan().source().authority().clone();
    let target = route.plan().destination().authority().clone();
    configure(&dst, &target, std::slice::from_ref(owner.placement()), 4096).await;
    let send = || ForwardingSourceMutation::SendAmqp {
        bytes: clean_amqp_message("id", b"work"),
    };
    assert!(matches!(
        src.commit_forwarding_source(&route, send(), 0, None, deadline())
            .await
            .unwrap()
            .outcome,
        IndexedApplyOutcome::Refused(BrokerError::RetainedCapacityExceeded { .. })
    ));
    escrow.acquire(&src, lease, deadline()).await.unwrap();
    let (_, bytes) = source_commit(&src, &route, send()).await;
    assert!(matches!(
        src.commit_forwarding_source(&route, send(), 0, None, deadline())
            .await
            .unwrap()
            .outcome,
        IndexedApplyOutcome::Refused(BrokerError::RetainedCapacityExceeded { .. })
    ));
    let mut worker =
        ForwardingDeliveryWorker::new(src.clone(), owner.clone(), vec![dst.clone()]).unwrap();
    assert!(matches!(
        worker.run_page(deadline()).await.unwrap()[0].outcome,
        Attempt::DestinationRefused(BrokerError::RetainedCapacityExceeded { .. })
    ));
    assert_eq!(source_ledger(&src, &owner).await.committed_bytes, bytes);
    assert_eq!(destination_quota(&dst, &target).await.committed_bytes, 0);
    escrow
        .acquire(&dst, Lease { slots: 2, ..lease }, deadline())
        .await
        .unwrap();
    assert!(matches!(
        worker.run_page(deadline()).await.unwrap()[0].outcome,
        Attempt::Completed { .. }
    ));
    assert_eq!(source_ledger(&src, &owner).await.committed_bytes, 0);
    assert_eq!(
        destination_quota(&dst, &target).await.committed_bytes,
        bytes
    );
    assert_eq!(
        src.commit_forwarding_source(&route, send(), 0, None, deadline())
            .await
            .unwrap()
            .outcome,
        IndexedApplyOutcome::Refused(BrokerError::NamespaceRateExceeded {
            limit: 1,
            window_millis: 2000
        })
    );
    source.clocks[0].now.store(2000, Ordering::SeqCst);
    let (_, second) = source_commit(&src, &route, send()).await;
    assert!(matches!(
        worker.run_page(deadline()).await.unwrap()[0].outcome,
        Attempt::DestinationRefused(BrokerError::NamespaceRateExceeded {
            limit: 1,
            window_millis: 2000
        })
    ));
    assert_eq!(source_ledger(&src, &owner).await.committed_bytes, second);
    assert_eq!(
        destination_quota(&dst, &target).await.committed_bytes,
        bytes
    );
    destination.clocks[0].now.store(2000, Ordering::SeqCst);
    assert!(matches!(
        worker.run_page(deadline()).await.unwrap()[0].outcome,
        Attempt::Completed { .. }
    ));
    assert_eq!(source_ledger(&src, &owner).await.committed_bytes, 0);
    assert_eq!(
        destination_quota(&dst, &target).await.committed_bytes,
        bytes + second
    );
    source.finish().await;
    destination.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn worker_enforces_destination_grant_and_quota_without_partial_effects() {
    let mut source = Graph::new("worker-source-quota", tenant(), true).await;
    let mut destination = Graph::new("worker-destination-quota", tenant(), true).await;
    source.elect(0).await;
    destination.elect(0).await;
    let source_router = source.router(2);
    let destination_router = destination.router(3);
    let from = path("from");
    let to = path("to");
    create_queue(&source_router, &from, false).await;
    create_queue(&destination_router, &to, true).await;
    let route = route(
        &source_router,
        &from,
        &destination_router,
        &to,
        ForwardingDestinationRole::Queue,
    )
    .await;
    let from_authority = route.plan().source().authority().clone();
    let to_authority = route.plan().destination().authority().clone();
    let bytes = clean_amqp_message("same-user-message-id", b"first");
    let (first, charge) = source_commit(
        &source_router,
        &route,
        ForwardingSourceMutation::SendAmqp {
            bytes: bytes.clone(),
        },
    )
    .await;
    let (second, _) = source_commit(
        &source_router,
        &route,
        ForwardingSourceMutation::SendAmqp { bytes },
    )
    .await;
    let original = source_ledger(&source_router, &from_authority).await;
    assert_eq!(
        (original.active_obligations, original.committed_bytes),
        (2, charge * 2)
    );
    let mut worker = ForwardingDeliveryWorker::new(
        source_router.clone(),
        from_authority.clone(),
        vec![destination_router.clone()],
    )
    .unwrap();
    let allowed = std::slice::from_ref(from_authority.placement());
    for (sources, limit, expected) in [
        (
            std::slice::from_ref(to_authority.placement()),
            charge,
            BrokerError::ForwardingDestinationNotAuthorized,
        ),
        (
            allowed,
            charge - 1,
            BrokerError::ForwardingDestinationQuotaExceeded {
                committed: charge,
                limit: charge - 1,
            },
        ),
    ] {
        configure(&destination_router, &to_authority, sources, limit).await;
        let before = clock(&destination_router).await;
        let attempts = worker.run_page(deadline()).await.unwrap();
        assert_eq!(attempts.len(), 2);
        for (attempt, sequence) in attempts.into_iter().zip([first, second]) {
            assert_eq!(attempt.operation.obligation_sequence(), sequence);
            assert!(
                matches!(attempt.outcome, Attempt::DestinationRefused(error) if error == expected)
            );
        }
        assert!(ready(&destination_router, &to).await.is_empty());
        assert_eq!(clock(&destination_router).await, before);
        assert_eq!(
            destination_quota(&destination_router, &to_authority).await,
            ForwardingDestinationQuota {
                limit_bytes: limit,
                committed_bytes: 0,
                committed_operations: 0,
            }
        );
        assert_eq!(
            source_ledger(&source_router, &from_authority).await,
            original
        );
    }

    configure(&destination_router, &to_authority, allowed, charge).await;
    let mut attempts = worker.run_page(deadline()).await.unwrap().into_iter();
    let delivered = attempts.next().unwrap();
    assert_eq!(delivered.operation.obligation_sequence(), first);
    assert!(
        matches!(delivered.outcome, Attempt::Completed { acknowledgement, released_bytes }
            if released_bytes == charge
                && acknowledgement.quota_charge() == DestinationQuotaCharge::ChargedOnce { bytes: charge }
                && acknowledgement.effect() == DestinationCommitEffect::QueueEnqueued { sequence: SequenceNumber::new(1) }
        )
    );
    let retained = attempts.next().unwrap();
    assert_eq!(retained.operation.obligation_sequence(), second);
    assert!(matches!(
        retained.outcome,
        Attempt::DestinationRefused(BrokerError::ForwardingDestinationQuotaExceeded { .. })
    ));
    assert_eq!(
        ready(&destination_router, &to).await,
        [SequenceNumber::new(1)]
    );
    assert_eq!(
        source_ledger(&source_router, &from_authority)
            .await
            .active_obligations,
        1
    );

    // A distinct operation with the same user message ID is a distinct
    // effect; the original quota refusal did not allocate a sequence.
    configure(&destination_router, &to_authority, allowed, charge * 2).await;
    let mut attempts = worker.run_page(deadline()).await.unwrap().into_iter();
    let delivered = attempts.next().unwrap();
    assert!(attempts.next().is_none());
    assert_eq!(delivered.operation.obligation_sequence(), second);
    assert!(
        matches!(delivered.outcome, Attempt::Completed { acknowledgement, .. }
        if acknowledgement.effect() == DestinationCommitEffect::QueueEnqueued { sequence: SequenceNumber::new(2) })
    );
    assert_eq!(
        ready(&destination_router, &to).await,
        [SequenceNumber::new(1), SequenceNumber::new(2)]
    );
    destination = destination.cold_reopen().await;
    destination.elect(1).await;
    let reopened = destination.router(1);
    assert_eq!(
        destination_quota(&reopened, &to_authority).await,
        ForwardingDestinationQuota {
            limit_bytes: charge * 2,
            committed_bytes: charge * 2,
            committed_operations: 2,
        }
    );
    assert_eq!(
        ready(&reopened, &to).await,
        [SequenceNumber::new(1), SequenceNumber::new(2)]
    );
    let settled = source_ledger(&source_router, &from_authority).await;
    assert_eq!(
        (settled.active_obligations, settled.committed_bytes),
        (0, 0)
    );
    source.finish().await;
    destination.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn worker_retains_oversized_pending_record_and_delivers_later_work() {
    use domain::{DurableProposalError, MAX_DURABLE_PROPOSAL_BYTES, ReceiveMode};

    let mut source = Graph::new("worker-source-size", tenant(), true).await;
    let mut destination = Graph::new("worker-destination-size", tenant(), true).await;
    source.elect(0).await;
    destination.elect(0).await;
    let source_router = source.router(1);
    let destination_router = destination.router(1);
    let from = path(&"a".repeat(260));
    let to = path(&"b".repeat(260));
    for (router, entity) in [(&source_router, &from), (&destination_router, &to)] {
        let result = router
            .propose(
                router.namespace(),
                entity.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        max_message_bytes: MAX_DURABLE_PROPOSAL_BYTES,
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        );
    }
    let route = route(
        &source_router,
        &from,
        &destination_router,
        &to,
        ForwardingDestinationRole::Queue,
    )
    .await;
    let from_authority = route.plan().source().authority().clone();
    let to_authority = route.plan().destination().authority().clone();
    // One entity path fits beside the raw send, but the two retained
    // placement authorities cannot both fit beside the stored record in V19.
    let result = source_router
        .propose(
            source_router.namespace(),
            from.clone(),
            CommandKind::Send {
                message_id: "large".into(),
                body: vec![0x41; MAX_DURABLE_PROPOSAL_BYTES - 479],
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        result.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    let result = source_router
        .propose_bound(
            from_authority.binding().clone(),
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
            deadline(),
        )
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(message))) = result.outcome
    else {
        panic!("expected source lock")
    };
    let (large, retained_bytes) = source_commit(
        &source_router,
        &route,
        ForwardingSourceMutation::CompleteLocked {
            sequence: message.sequence,
            lock_token: message.lock.unwrap().token,
        },
    )
    .await;
    let small = ForwardingSourceMutation::SendAmqp {
        bytes: clean_amqp_message("small", b"ready"),
    };
    let mut smaller = Vec::new();
    for _ in 0..4 {
        smaller.push(source_commit(&source_router, &route, small.clone()).await);
    }
    let limit = 2 * MAX_DURABLE_PROPOSAL_BYTES as u64;
    configure(
        &destination_router,
        &to_authority,
        std::slice::from_ref(from_authority.placement()),
        limit,
    )
    .await;
    let mut worker = ForwardingDeliveryWorker::new(
        source_router.clone(),
        from_authority.clone(),
        vec![destination_router.clone()],
    )
    .unwrap();
    let attempts = worker.run_page(deadline()).await.unwrap();
    assert_eq!(attempts.len(), 4);
    assert_eq!(attempts[0].operation.obligation_sequence(), large);
    assert!(matches!(
        attempts[0].outcome,
        Attempt::DestinationUnconfirmed(PrimaryError::InvalidCommand(
            DurableProposalError::TooLarge
        ))
    ));
    for (attempt, &(sequence, bytes)) in attempts[1..].iter().zip(&smaller[..3]) {
        assert_eq!(attempt.operation.obligation_sequence(), sequence);
        assert!(
            matches!(attempt.outcome, Attempt::Completed { released_bytes, .. } if released_bytes == bytes)
        );
    }
    let (new_sequence, small_bytes) = source_commit(&source_router, &route, small).await;
    let attempts = worker.run_page(deadline()).await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].operation.obligation_sequence(), smaller[3].0);
    assert!(matches!(attempts[0].outcome, Attempt::Completed { .. }));
    let attempts = worker.run_page(deadline()).await.unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].operation.obligation_sequence(), large);
    assert!(matches!(
        attempts[0].outcome,
        Attempt::DestinationUnconfirmed(_)
    ));
    assert_eq!(attempts[1].operation.obligation_sequence(), new_sequence);
    assert!(matches!(attempts[1].outcome, Attempt::Completed { .. }));
    assert_eq!(
        ready(&destination_router, &to).await,
        (1..=5).map(SequenceNumber::new).collect::<Vec<_>>()
    );
    assert_eq!(
        destination_quota(&destination_router, &to_authority).await,
        ForwardingDestinationQuota {
            limit_bytes: limit,
            committed_bytes: small_bytes * 5,
            committed_operations: 5,
        }
    );
    let pending = source_ledger(&source_router, &from_authority).await;
    assert_eq!(
        (pending.active_obligations, pending.committed_bytes),
        (1, retained_bytes)
    );
    source.finish().await;
    destination.finish().await;
}

#[cfg(feature = "consensus-driver-testkit")]
#[tokio::test(flavor = "current_thread")]
async fn worker_recovers_lost_commit_replies_from_both_cold_stores() {
    use domain::{MessageContent, OverlayProperty, ReceiveMode};
    let mut source = Graph::new("worker-source-restart", tenant(), true).await;
    let mut destination = Graph::new("worker-destination-restart", tenant(), true).await;
    source.elect(0).await;
    destination.elect(0).await;
    let source_router = source.router(2);
    let destination_router = destination.router(3);
    let from = path("from");
    let to = path("to");
    let subscription = sub_name("copy");
    let copy = to.subscription(&subscription).unwrap();
    create_queue(&source_router, &from, false).await;
    for kind in [
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
        CommandKind::CreateSubscription {
            name: subscription,
            config: SubscriptionConfig::default(),
        },
    ] {
        let result = destination_router
            .propose(destination_router.namespace(), to.clone(), kind, deadline())
            .await
            .unwrap();
        assert!(matches!(result.outcome, IndexedApplyOutcome::Applied(_)));
    }
    let route = route(
        &source_router,
        &from,
        &destination_router,
        &to,
        ForwardingDestinationRole::Topic,
    )
    .await;
    let from_authority = route.plan().source().authority().clone();
    let to_authority = route.plan().destination().authority().clone();
    let mut worker = ForwardingDeliveryWorker::new(
        source_router.clone(),
        from_authority.clone(),
        vec![destination_router.clone()],
    )
    .unwrap();

    // Move a real held source message with a copy-local overlay, not a
    // synthesized acknowledgement or an ambiguous original send replay.
    let content = clean_amqp_message("copied", b"payload");
    let sent = source_router
        .propose_bound(
            from_authority.binding().clone(),
            CommandKind::SendContent {
                content: MessageContent::AmqpTextIds(content.clone()),
            },
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        sent.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    let receive = CommandKind::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: None,
        session: None,
    };
    let locked = source_router
        .propose_bound(
            from_authority.binding().clone(),
            receive.clone(),
            deadline(),
        )
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(locked))) = locked.outcome
    else {
        panic!("expected source lock")
    };
    let overlay = OverlayProperty {
        name: "color".into(),
        value: b"\xa1\x04blue".to_vec(),
    };
    let patched = source_router
        .propose_bound(
            from_authority.binding().clone(),
            CommandKind::AbandonWithPatch {
                sequence: locked.sequence,
                lock_token: locked.lock.unwrap().token,
                patch: vec![overlay.clone()],
            },
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        patched.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Abandoned {
            dead_lettered: false
        })
    );
    let locked = source_router
        .propose_bound(
            from_authority.binding().clone(),
            receive.clone(),
            deadline(),
        )
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(locked))) = locked.outcome
    else {
        panic!("expected patched source lock")
    };
    let (sequence, source_charge) = source_commit(
        &source_router,
        &route,
        ForwardingSourceMutation::CompleteLocked {
            sequence: locked.sequence,
            lock_token: locked.lock.unwrap().token,
        },
    )
    .await;
    assert!(ready(&source_router, &from).await.is_empty());
    let destination_charge = (content.len() + overlay.name.len() + overlay.value.len() + 5) as u64;
    configure(
        &destination_router,
        &to_authority,
        std::slice::from_ref(from_authority.placement()),
        destination_charge,
    )
    .await;
    worker.lose_next_destination_reply();
    let attempt = worker.run_page(deadline()).await.unwrap().pop().unwrap();
    assert_eq!(attempt.operation.obligation_sequence(), sequence);
    assert!(matches!(
        attempt.outcome,
        Attempt::DestinationUnconfirmed(PrimaryError::Unknown)
    ));
    let first_term = destination.replicas[0].driver_status().term;
    let first_index = destination.leader_last_index(0);
    assert_eq!(
        ready(&destination_router, &copy).await,
        [SequenceNumber::new(1)]
    );
    let held = source_ledger(&source_router, &from_authority).await;
    assert_eq!(
        (held.active_obligations, held.committed_bytes),
        (1, source_charge)
    );
    let charged = ForwardingDestinationQuota {
        limit_bytes: destination_charge,
        committed_bytes: destination_charge,
        committed_operations: 1,
    };
    assert_eq!(
        destination_quota(&destination_router, &to_authority).await,
        charged
    );
    // The same committed receipt remains answerable after grant revocation.
    configure(&destination_router, &to_authority, &[], destination_charge).await;
    let destination_clock = clock(&destination_router).await;
    drop(worker);

    source = source.cold_reopen().await;
    destination = destination.cold_reopen().await;
    source.elect(1).await;
    destination.elect(1).await;
    let reopened_source = source.router(1);
    let reopened_destination = destination.router(1);
    assert!(destination.replicas[1].driver_status().term > first_term);
    assert_eq!(source_ledger(&reopened_source, &from_authority).await, held);
    assert_eq!(
        destination_quota(&reopened_destination, &to_authority).await,
        charged
    );
    let mut worker = ForwardingDeliveryWorker::new(
        reopened_source.clone(),
        from_authority.clone(),
        vec![reopened_destination.clone()],
    )
    .unwrap();
    worker.lose_next_source_reply();
    let resumed = worker.run_page(deadline()).await.unwrap().pop().unwrap();
    assert_eq!(resumed.operation, attempt.operation);
    let Attempt::SourceUnconfirmed {
        acknowledgement,
        error: PrimaryError::Unknown,
    } = resumed.outcome
    else {
        panic!(
            "expected the original committed receipt on retry: {:?}",
            resumed.outcome
        )
    };
    assert_eq!(
        acknowledgement.status(),
        DestinationDeliveryStatus::DuplicateAlreadyCommitted
    );
    assert_eq!(
        acknowledgement.quota_charge(),
        DestinationQuotaCharge::ZeroDuplicate
    );
    assert_eq!(
        (
            acknowledgement.destination_term(),
            acknowledgement.destination_commit_index()
        ),
        (first_term, first_index)
    );
    assert_eq!(
        acknowledgement.effect(),
        DestinationCommitEffect::TopicPublished {
            sequence: SequenceNumber::new(1),
            copied_subscriptions: 1,
        }
    );
    assert_eq!(clock(&reopened_destination).await, destination_clock);
    drop(worker);

    source = source.cold_reopen().await;
    destination = destination.cold_reopen().await;
    source.elect(1).await;
    destination.elect(1).await;
    let reopened_source = source.router(3);
    let reopened_destination = destination.router(2);
    let mut worker = ForwardingDeliveryWorker::new(
        reopened_source.clone(),
        from_authority.clone(),
        vec![reopened_destination.clone()],
    )
    .unwrap();
    assert!(worker.run_page(deadline()).await.unwrap().is_empty());
    let completed = source_ledger(&reopened_source, &from_authority).await;
    assert_eq!(
        (completed.active_obligations, completed.committed_bytes),
        (0, 0)
    );
    assert_eq!(
        completed.next_obligation_sequence,
        held.next_obligation_sequence
    );
    let repeated = reopened_source
        .complete_forwarding_obligation(
            from_authority.clone(),
            sequence,
            &DestinationDeliveryOutcome::Acknowledged(acknowledgement),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        repeated.outcome,
        IndexedApplyOutcome::Refused(BrokerError::ForwardingObligationNotPending { sequence },)
    );
    assert_eq!(
        source_ledger(&reopened_source, &from_authority).await,
        completed
    );
    assert_eq!(
        destination_quota(&reopened_destination, &to_authority).await,
        charged
    );
    assert_eq!(
        ready(&reopened_destination, &copy).await,
        [SequenceNumber::new(1)]
    );
    let locked = reopened_destination
        .propose(reopened_destination.namespace(), copy, receive, deadline())
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = locked.outcome
    else {
        panic!("expected the committed copy")
    };
    let envelope = delivery.envelope.unwrap();
    assert_eq!(envelope.as_bytes(), content);
    assert_eq!(envelope.overlay(), &[overlay]);
    source.finish().await;
    destination.finish().await;
}
