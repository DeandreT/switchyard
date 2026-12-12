use super::*;
use cluster::consensus::driver::primary::NamespaceLeases;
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
