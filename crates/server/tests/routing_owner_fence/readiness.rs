use super::*;
use cluster::consensus::driver::primary::ReadQuery;
use server::{
    DEFAULT_SWEEP_INTERVAL,
    observability::{Check, Observer, View},
};

fn supervise(
    router: &PrimaryRouter,
    stop: &ShutdownTrigger,
) -> (View, JoinHandle<std::convert::Infallible>) {
    let worker = Observer::local(router.clone(), stop.clone(), DEFAULT_SWEEP_INTERVAL);
    (worker.view(), tokio::spawn(worker.run()))
}

async fn stop_sampling(task: JoinHandle<std::convert::Infallible>) {
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

async fn applied(view: &View) {
    wait_for("fresh applied owner barrier", || {
        view.snapshot().applied == Check::Ready
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_follows_the_serving_route_and_expires_without_refresh() {
    let mut group = ReplicatedCluster::with_limits(1_000, 300, 1).await;
    let router = group.forward_router(2);
    let stop = ShutdownTrigger::default();
    let worker = Observer::local(router.clone(), stop.clone(), DEFAULT_SWEEP_INTERVAL);
    let view = worker.view();
    assert_eq!(view.snapshot().authority, Check::Unknown);
    group.wait_for_leader(0).await;
    let task = tokio::spawn(worker.run());
    applied(&view).await;
    let first = view.snapshot();
    let old = first.barrier.unwrap();
    assert_eq!(old.owner, 1);
    assert_eq!(old.applied, old.committed);
    assert_eq!(first.keys, Check::NotRequired);
    for check in [
        first.storage,
        first.trust,
        first.clock,
        first.timers,
        first.reads,
        first.writes,
        first.maintenance,
        first.ready,
    ] {
        assert_eq!(check, Check::Unknown);
    }
    assert_eq!(group.total_samples(), 0);
    // Disconnect the follower while its cached leader is still correct by
    // identity. A real failed read immediately revokes the cached success.
    group.controls[2].enable_process_fixture();
    group.controls[2].block([1, 2, 0]);
    assert!(matches!(
        router
            .read(
                router.namespace(),
                ReadQuery::LastAppliedTime,
                Instant::now() + Duration::from_secs(1)
            )
            .await,
        Err(PrimaryError::Unavailable)
    ));
    assert_eq!(router.ingress().unwrap().leader, old.owner);
    assert_eq!(view.snapshot().authority, Check::Unready);
    assert!(view.snapshot().live);
    group.controls[2].block([0; 3]);
    applied(&view).await;
    let winner = group.failover_from(0).await;
    wait_for("new majority and a new matched barrier", || {
        view.snapshot().barrier.is_some_and(|b| {
            b.term > old.term && b.owner == winner as u64 + 1 && b.applied >= b.read_index
        })
    })
    .await;
    stop_sampling(task).await;
    let last = view.snapshot().barrier.unwrap();
    for _ in 0..100 {
        assert_eq!(view.snapshot().barrier, Some(last));
    }
    wait_for("cached success expired", || {
        view.snapshot().authority == Check::Unknown
    })
    .await;
    assert!(view.snapshot().barrier.is_none());
    let (draining, task) = supervise(&router, &stop);
    applied(&draining).await;
    stop.request();
    assert_eq!(draining.snapshot().authority, Check::Unready);
    assert!(draining.snapshot().live);
    stop_sampling(task).await;
    group.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_term_recovery_needs_a_new_barrier() {
    let group = ReplicatedCluster::with_limits(1_000, 300, 1).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(2);
    let (view, task) = supervise(&router, &ShutdownTrigger::default());
    applied(&view).await;
    stop_sampling(task).await;
    let original = router.ingress().unwrap();
    group.controls[2].enable_process_fixture();
    group.controls[2].block([1, 2, 0]);
    group.replicas[2].campaign().unwrap().wait().await.unwrap();
    wait_for("isolated pre-election", || {
        router.ingress().unwrap().role == Role::PreCandidate
    })
    .await;
    assert_ne!(view.snapshot().authority, Check::Ready);
    group.controls[2].block([0; 3]);
    wait_for("heartbeat restores the same leader", || {
        let now = router.ingress().unwrap();
        now.role == Role::Follower && now.leader == original.leader
    })
    .await;
    let restored = router.ingress().unwrap();
    assert_eq!(
        (restored.term, restored.losses),
        (original.term, original.losses)
    );
    assert!(restored.generation > original.generation);
    let stale = view.snapshot();
    assert!(stale.age.unwrap() < server::DEFAULT_REPLICATED_REQUEST_TIMEOUT);
    assert_eq!(stale.authority, Check::Unknown);
    let (new, task) = supervise(&router, &ShutdownTrigger::default());
    applied(&new).await;
    stop_sampling(task).await;
    group.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_reports_committed_but_unapplied_without_claiming_a_read() {
    let group = ReplicatedCluster::with_limits(1_000, 300, 1).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(1);
    let (view, task) = supervise(&router, &ShutdownTrigger::default());
    applied(&view).await;
    let idle = view.snapshot().barrier.unwrap();
    group.controls[0].pause_application(true);
    let write = router.propose(
        router.namespace(),
        EntityPath::new("held").unwrap(),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
        Instant::now() + Duration::from_secs(5),
    );
    let (result, ()) = tokio::join!(write, async {
        wait_for("commit advanced through the stalled application", || {
            let sample = view.snapshot();
            sample.applied == Check::Unready
                && sample.caught_up == Check::Unready
                && sample.barrier.is_some_and(|b| {
                    b.applied == idle.applied
                        && b.read_index > b.applied
                        && b.committed >= b.read_index
                })
        })
        .await;
        assert_eq!(group.replicas[0].status().originals, 1);
        group.controls[0].pause_application(false);
    });
    let accepted = result.unwrap();
    applied(&view).await;
    let caught = view.snapshot().barrier.unwrap();
    assert_eq!(caught.applied, accepted.raft_index);
    assert_eq!(caught.committed, caught.applied);
    // Hold a second committed original past the forwarded caller deadline.
    // A successful observation after apply must not settle or replay it.
    group.controls[0].pause_application(true);
    let lost = router
        .propose(
            router.namespace(),
            EntityPath::new("ambiguous").unwrap(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            Instant::now() + Duration::from_secs(2),
        )
        .await;
    assert!(matches!(lost, Err(PrimaryError::Unknown)));
    let committed = group.replicas[0].driver_status().observed_commit;
    assert_eq!(committed, accepted.raft_index + 1);
    assert_eq!(view.snapshot().pre_admission_full, Some(0));
    group.controls[0].pause_application(false);
    wait_for("new barrier covers ambiguous original", || {
        view.snapshot()
            .barrier
            .is_some_and(|b| b.applied == committed && b.read_index == committed)
    })
    .await;
    sleep(server::DEFAULT_REPLICATED_REQUEST_TIMEOUT).await;
    assert_eq!(view.snapshot().applied, Check::Ready);
    assert_eq!(group.total_samples(), 2);
    assert_eq!(group.replicas[0].driver_status().observed_last, committed);
    stop_sampling(task).await;
    group.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_isolated_incumbent_probe_cannot_take_the_only_original() {
    let group = ReplicatedCluster::with_limits(1_000, 300, 1).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(0);
    let (view, task) = supervise(&router, &ShutdownTrigger::default());
    applied(&view).await;
    let incumbent = view.snapshot().barrier.unwrap();
    group.controls[0].block([2, 3, 0]);
    wait_for("outstanding observation on isolated leader", || {
        router.ingress().unwrap().free_slots == 3
    })
    .await;
    assert_eq!(group.replicas[0].status().originals, 0);
    let caller = router.read(
        router.namespace(),
        ReadQuery::LastAppliedTime,
        Instant::now() + Duration::from_secs(3),
    );
    let (result, ()) = tokio::join!(caller, async {
        wait_for("caller owns the single credit during observation", || {
            group.replicas[0].status().originals == 1
        })
        .await;
        wait_for("barrier failed without a majority", || {
            view.snapshot().authority == Check::Unready
        })
        .await;
        assert!(view.snapshot().live);
        assert_eq!(group.replicas[0].driver_status().role, Role::Leader);
        assert_eq!(group.replicas[0].driver_status().term, incumbent.term);
        group.controls[0].block([0; 3]);
    });
    assert!(result.is_ok());
    applied(&view).await;
    assert_eq!(group.total_samples(), 0);
    stop_sampling(task).await;
    group.replicas[0].retire();
    assert_eq!(view.snapshot().authority, Check::Unready);
    group.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_saturated_ingress_refuses_excess_before_mutation_and_recovers() {
    let group = ReplicatedCluster::start(1_000, 300).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(0);
    group.controls[0].block([2, 3, 0]);
    let mut calls = Vec::new();
    for _ in 0..4 {
        let route = router.clone();
        calls.push(tokio::spawn(async move {
            route
                .read(
                    route.namespace(),
                    ReadQuery::LastAppliedTime,
                    Instant::now() + Duration::from_secs(5),
                )
                .await
        }));
    }
    wait_for("all ingress permits held", || {
        router.ingress().unwrap().free_slots == 0 && group.replicas[0].status().originals == 4
    })
    .await;
    let (view, task) = supervise(&router, &ShutdownTrigger::default());
    let excess = router
        .propose(
            router.namespace(),
            EntityPath::new("excess").unwrap(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            Instant::now() + Duration::from_secs(5),
        )
        .await;
    assert!(matches!(excess, Err(PrimaryError::Unavailable)));
    assert_eq!(view.snapshot().pre_admission_full, Some(1));
    wait_for("sustained pressure", || {
        view.snapshot().pressure == Check::Unready
    })
    .await;
    assert_eq!(view.snapshot().ready, Check::Unready);
    assert!(view.snapshot().live);
    assert_eq!(group.replicas[0].status().originals, 4);
    group.controls[0].block([0; 3]);
    for call in calls {
        call.await.unwrap().unwrap();
    }
    applied(&view).await;
    assert_eq!(view.snapshot().pressure, Check::Ready);
    assert_eq!(group.total_samples(), 0);
    stop_sampling(task).await;
    group.finish().await;
}
