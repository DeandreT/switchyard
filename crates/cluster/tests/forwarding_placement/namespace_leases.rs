use super::*;
use cluster::consensus::driver::primary::NamespaceLeases;
use domain::admission::NamespaceRate;
use domain::{
    BrokerError, CommandOutcome, IndexedApplyOutcome as Outcome, ReceiveMode, admission::Lease,
};

fn lease(epoch: u64, slots: u64, expires: u64) -> Lease {
    Lease {
        epoch,
        slots,
        expires: Timestamp::from_millis(expires),
    }
}

async fn submit(r: &PrimaryRouter, kind: CommandKind) -> Outcome {
    r.propose(r.namespace(), path("inbox"), kind, deadline())
        .await
        .unwrap()
        .outcome
}

async fn create(r: &PrimaryRouter) {
    assert_eq!(
        submit(
            r,
            CommandKind::CreateQueue {
                config: QueueConfig::default()
            }
        )
        .await,
        Outcome::Applied(CommandOutcome::QueueCreated)
    );
}

async fn send(r: &PrimaryRouter, id: &str) -> Outcome {
    submit(
        r,
        CommandKind::Send {
            message_id: id.into(),
            body: vec![42],
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )
    .await
}

fn sent(result: Outcome, sequence: u64) {
    assert_eq!(
        result,
        Outcome::Applied(CommandOutcome::Sent {
            sequence: SequenceNumber::new(sequence)
        })
    );
}

fn exhausted(result: Outcome) {
    assert!(
        matches!(
            result,
            Outcome::Refused(BrokerError::RetainedCapacityExceeded { .. })
        ),
        "{result:?}"
    );
}

fn committed(result: Outcome) {
    assert!(
        matches!(
            result,
            Outcome::Applied(CommandOutcome::NamespaceLeaseCommitted { .. })
        ),
        "{result:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_leases_reservation_survives_unavailable_install() {
    let mut root = Graph::new("root", tenant(), true).await;
    let mut borrower = Graph::new("borrower", tenant(), true).await;
    if root.placement.fingerprint() > borrower.placement.fingerprint() {
        std::mem::swap(&mut root, &mut borrower);
    }
    root.elect(0).await;
    borrower.elect(0).await;
    let authority = root.router(1);
    let stale = borrower.router(1);
    let escrow = NamespaceLeases::provision(&[authority.clone(), stale.clone()], 1, deadline())
        .await
        .unwrap();
    create(&stale).await;
    borrower = borrower.cold_reopen().await;
    borrower.elect(1).await;
    let live = borrower.router(1);
    let grant = lease(1, 1, 5000);
    assert!(matches!(
        escrow.acquire(&stale, grant, deadline()).await,
        Err(PrimaryError::Unknown)
    ));
    exhausted(send(&live, "not-installed").await);
    exhausted(
        escrow
            .acquire(&authority, grant, deadline())
            .await
            .unwrap()
            .outcome,
    );
    committed(
        escrow
            .acquire(&live, grant, deadline())
            .await
            .unwrap()
            .outcome,
    );
    sent(send(&live, "recovered").await, 1);
    root.finish().await;
    borrower.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_rate_survives_reopen_epoch_changes_and_window_edges() {
    let mut a = Graph::new("rate-a", tenant(), true).await;
    let mut b = Graph::new("rate-b", tenant(), true).await;
    a.elect(0).await;
    b.elect(0).await;
    let rate = NamespaceRate {
        originals: 2,
        window_millis: 3000,
    };
    let ra = a.router(2);
    let rb = b.router(2);
    let escrow = NamespaceLeases::provision_rated(&[ra.clone(), rb.clone()], 8, rate, deadline())
        .await
        .unwrap();
    let first = lease(1, 4, 2500);
    let limited = Outcome::Refused(BrokerError::NamespaceRateExceeded {
        limit: 1,
        window_millis: 3000,
    });
    for r in [&ra, &rb] {
        create(r).await;
        committed(escrow.acquire(r, first, deadline()).await.unwrap().outcome);
        sent(send(r, "first").await, 1);
        assert_eq!(send(r, "second").await, limited);
    }
    a = a.cold_reopen().await;
    b = b.cold_reopen().await;
    a.elect(1).await;
    b.elect(1).await;
    let ra = a.router(3);
    let rb = b.router(3);
    let members = [rb.clone(), ra.clone()];
    assert!(matches!(
        NamespaceLeases::provision(&members, 8, deadline()).await,
        Err(PrimaryError::Read(BrokerError::NamespaceLeaseConflict))
    ));
    let escrow = NamespaceLeases::provision_rated(&members, 8, rate, deadline())
        .await
        .unwrap();
    for r in [&ra, &rb] {
        committed(escrow.acquire(r, first, deadline()).await.unwrap().outcome);
        assert_eq!(send(r, "second").await, limited);
    }
    a.clocks[1].now.store(2500, Ordering::SeqCst);
    exhausted(send(&ra, "second").await);
    committed(
        escrow
            .reclaim(&ra, first, deadline())
            .await
            .unwrap()
            .outcome,
    );
    committed(
        escrow
            .acquire(&ra, lease(2, 4, 6000), deadline())
            .await
            .unwrap()
            .outcome,
    );
    a.clocks[1].now.store(2999, Ordering::SeqCst);
    assert_eq!(send(&ra, "second").await, limited);
    a.clocks[1].now.store(3000, Ordering::SeqCst);
    sent(send(&ra, "second").await, 2);
    a.clocks[1].now.store(2999, Ordering::SeqCst);
    assert_eq!(send(&ra, "third").await, limited);
    b.clocks[1].now.store(3000, Ordering::SeqCst);
    exhausted(send(&rb, "still-expired").await);
    a.finish().await;
    b.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_leases_due_publications_make_atomic_progress() {
    let mut graph = Graph::new("scheduled", tenant(), true).await;
    graph.elect(0).await;
    let r = graph.router(1);
    let escrow = NamespaceLeases::provision_rated(
        std::slice::from_ref(&r),
        3,
        NamespaceRate {
            originals: 2,
            window_millis: 3000,
        },
        deadline(),
    )
    .await
    .unwrap();
    committed(
        escrow
            .acquire(&r, lease(1, 3, 5000), deadline())
            .await
            .unwrap()
            .outcome,
    );
    assert_eq!(
        submit(
            &r,
            CommandKind::CreateTopic {
                config: TopicConfig::default()
            }
        )
        .await,
        Outcome::Applied(CommandOutcome::TopicCreated)
    );
    for name in ["first", "second"] {
        assert!(matches!(
            submit(
                &r,
                CommandKind::CreateSubscription {
                    name: sub_name(name),
                    config: SubscriptionConfig::default()
                }
            )
            .await,
            Outcome::Applied(_)
        ));
    }
    for id in ["one", "two"] {
        assert!(matches!(
            submit(
                &r,
                CommandKind::Send {
                    message_id: id.into(),
                    body: vec![42],
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(2000)),
                    envelope: None,
                }
            )
            .await,
            Outcome::Applied(_)
        ));
    }
    graph = graph.cold_reopen().await;
    graph.elect(1).await;
    let r = graph.router(1);
    assert_eq!(
        submit(&r, CommandKind::ActivateScheduled).await,
        Outcome::Refused(BrokerError::NamespaceRateExceeded {
            limit: 2,
            window_millis: 3000
        })
    );
    graph.clocks[1].now.store(3000, Ordering::SeqCst);
    for id in ["one", "two"] {
        assert!(matches!(
            submit(&r, CommandKind::ActivateScheduled).await,
            Outcome::Applied(CommandOutcome::ScheduledActivated { activated: 1, .. })
        ));
        if id == "one" {
            exhausted(submit(&r, CommandKind::ActivateScheduled).await);
        }
        for name in ["first", "second"] {
            let sub = path("inbox").subscription(&sub_name(name)).unwrap();
            let result = r
                .propose(
                    r.namespace(),
                    sub,
                    CommandKind::Receive {
                        mode: ReceiveMode::ReceiveAndDelete,
                        lock_duration_millis: None,
                        session: None,
                    },
                    deadline(),
                )
                .await
                .unwrap();
            let Outcome::Applied(CommandOutcome::Received(Some(message))) = result.outcome else {
                panic!("missing copy")
            };
            assert_eq!(message.message_id, id);
        }
    }
    graph.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_leases_conserve_across_independent_groups_and_fjall_failover() {
    let mut a = Graph::new("a", tenant(), true).await;
    let mut b = Graph::new("b", tenant(), true).await;
    a.elect(0).await;
    b.elect(0).await;
    let ra = a.router(3);
    let rb = b.router(3);
    let escrow = NamespaceLeases::provision(&[ra.clone(), rb.clone()], 3, deadline())
        .await
        .unwrap();
    create(&ra).await;
    create(&rb).await;
    exhausted(send(&ra, "no-lease").await);
    let first = lease(1, 3, 3000);
    let second = lease(1, 2, 8000);
    for _ in 0..2 {
        committed(
            escrow
                .acquire(&ra, first, deadline())
                .await
                .unwrap()
                .outcome,
        );
    }
    assert_eq!(
        escrow
            .acquire(&ra, lease(1, 1, 3000), deadline())
            .await
            .unwrap()
            .outcome,
        Outcome::Refused(BrokerError::NamespaceLeaseConflict)
    );
    sent(send(&ra, "retained").await, 1);
    exhausted(
        escrow
            .acquire(&rb, second, deadline())
            .await
            .unwrap()
            .outcome,
    );
    exhausted(send(&rb, "uncommitted").await);
    a = a.cold_reopen().await;
    b = b.cold_reopen().await;
    a.elect(1).await;
    b.elect(1).await;
    let ra = a.router(1);
    let rb = b.router(1);
    let escrow = NamespaceLeases::provision(&[rb.clone(), ra.clone()], 3, deadline())
        .await
        .unwrap();
    assert_eq!(
        escrow
            .reclaim(&ra, first, deadline())
            .await
            .unwrap()
            .outcome,
        Outcome::Refused(BrokerError::NamespaceLeaseConflict)
    );
    a.clocks[1].now.store(3000, Ordering::SeqCst);
    exhausted(send(&ra, "expired").await);
    exhausted(
        escrow
            .acquire(&rb, second, deadline())
            .await
            .unwrap()
            .outcome,
    );
    committed(
        escrow
            .reclaim(&ra, first, deadline())
            .await
            .unwrap()
            .outcome,
    );
    exhausted(
        escrow
            .acquire(&rb, lease(1, 3, 8000), deadline())
            .await
            .unwrap()
            .outcome,
    );
    committed(
        escrow
            .acquire(&rb, second, deadline())
            .await
            .unwrap()
            .outcome,
    );
    sent(send(&rb, "b1").await, 1);
    sent(send(&rb, "b2").await, 2);
    exhausted(send(&rb, "full").await);
    let Outcome::Applied(CommandOutcome::Received(Some(message))) = submit(
        &ra,
        CommandKind::Receive {
            mode: ReceiveMode::ReceiveAndDelete,
            lock_duration_millis: None,
            session: None,
        },
    )
    .await
    else {
        panic!("retained work was evicted")
    };
    assert_eq!(message.message_id, "retained");
    committed(
        escrow
            .reclaim(&ra, first, deadline())
            .await
            .unwrap()
            .outcome,
    );
    committed(
        escrow
            .acquire(&ra, lease(2, 1, 8000), deadline())
            .await
            .unwrap()
            .outcome,
    );
    assert_eq!(
        escrow
            .reclaim(&ra, first, deadline())
            .await
            .unwrap()
            .outcome,
        Outcome::Refused(BrokerError::NamespaceLeaseConflict)
    );
    sent(send(&ra, "a2").await, 2);
    exhausted(send(&ra, "full").await);
    a.finish().await;
    b.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_leases_isolate_namespaces_and_require_quorum() {
    let mut a = Graph::new("a", tenant(), true).await;
    let mut b = Graph::new("a", NamespaceName::new("other").unwrap(), true).await;
    a.elect(0).await;
    b.elect(0).await;
    let ra = a.router(1);
    let rb = b.router(1);
    assert!(matches!(
        NamespaceLeases::provision(&[ra.clone(), rb.clone()], 1, deadline()).await,
        Err(PrimaryError::PlacementMismatch)
    ));
    for r in [&ra, &rb] {
        let escrow = NamespaceLeases::provision(std::slice::from_ref(r), 1, deadline())
            .await
            .unwrap();
        create(r).await;
        committed(
            escrow
                .acquire(r, lease(1, 1, 3000), deadline())
                .await
                .unwrap()
                .outcome,
        );
        sent(send(r, "independent").await, 1);
        exhausted(send(r, "full").await);
    }
    let escrow = NamespaceLeases::provision(std::slice::from_ref(&ra), 1, deadline())
        .await
        .unwrap();
    a.replicas[1].retire();
    a.replicas[2].retire();
    let before = a.leader_last_index(0);
    assert!(matches!(
        escrow
            .reclaim(
                &ra,
                lease(1, 1, 3000),
                Instant::now() + Duration::from_millis(500)
            )
            .await,
        Err(PrimaryError::Unavailable)
    ));
    assert_eq!(a.leader_last_index(0), before);
    a.finish().await;
    b.finish().await;
}
