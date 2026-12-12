use super::*;
#[path = "../operator/mod.rs"]
mod operator;
use cluster::consensus::driver::primary::ReadQuery;
use server::{
    DEFAULT_SWEEP_INTERVAL,
    observability::{Check, Observer, View},
};

fn stamps(group: &ReplicatedCluster) -> u64 {
    group
        .clocks
        .iter()
        .map(|clock| clock.stamps.load(Ordering::Relaxed))
        .sum()
}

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
async fn operator_scrapes_cannot_refresh_or_mask_loss() -> TestResult {
    use server::observability::operator::Operator;
    let root = TempDir::new()?;
    let path = root.path();
    let tls = operator::setup(path);
    let auth = operator::bearer("operator");
    let load = |address| {
        Operator::load(
            address,
            "tenant",
            &path.join("ops.pem"),
            &path.join("ops-key.pem"),
            &path.join("ops.json"),
        )
    };
    assert!(load("0.0.0.0:0".parse()?).is_err());
    let group = ReplicatedCluster::start(1_000, 300).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(2);
    let broker = Broker::spawn_replicated(router.clone(), Handle::current());
    let mut tcp = AmqpListener::new(broker.handle(), NamespaceName::new("tenant")?)
        .into_tcp_service(TcpListener::bind("127.0.0.1:0").await?);
    let retire = tcp.retirement_handle();
    let observer = Observer::local(
        router.clone(),
        ShutdownTrigger::default(),
        DEFAULT_SWEEP_INTERVAL,
    )
    .with_listeners(&tcp, None);
    let view = observer.view();
    let listener = load("127.0.0.1:0".parse()?)?.bind(view.clone()).await?;
    let address = listener.address()?;
    let export = tokio::spawn(listener.serve());
    let tcp_task = tokio::spawn(async move {
        tcp.serve().await;
        tcp.finish().await;
    });
    let get = |path| operator::get(&tls, address, path, &auth);
    assert_eq!(get("/ready").await.0, 503);
    let handle = observer.timer_handle(broker.handle());
    let refresh = tokio::spawn(observer.run());
    applied(&view).await;
    assert_eq!(get("/live").await.0, 200);
    assert_eq!(get("/ready").await.0, 503);
    let timer = TimerThread::spawn(handle, DEFAULT_SWEEP_INTERVAL)?;
    wait_for("timer confirmation", || {
        view.snapshot().ready == Check::Ready
    })
    .await;
    assert_eq!(get("/ready").await.0, 200);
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
    assert_eq!(get("/ready").await.0, 503);
    assert_eq!(get("/live").await.0, 200);
    group.controls[2].block([0; 3]);
    wait_for("fresh authority and timers", || {
        view.snapshot().ready == Check::Ready
    })
    .await;
    timer.stop().await;
    stop_sampling(refresh).await;
    assert_eq!(get("/ready").await.0, 200);
    let before = (group.total_samples(), stamps(&group));
    let mut requests = tokio::task::JoinSet::new();
    for i in 0..60 {
        let tls = tls.clone();
        let valid = auth.clone();
        let denied = operator::bearer(&format!("private-{i}"));
        requests.spawn(async move {
            assert_eq!(
                operator::get(&tls, address, "/metrics", &denied).await,
                (401, String::new())
            );
            let (code, body) = operator::get(&tls, address, "/metrics", &valid).await;
            assert_eq!(code, 200);
            assert!(body.lines().count() <= 59);
            assert_eq!(body.matches("switchyard_timer_check{").count(), 7);
            for private in [
                "tenant",
                "private-",
                "orders",
                "namespace-",
                "operator",
                "key-1",
                "127.0.0.1",
                "receipt",
            ] {
                assert!(!body.contains(private));
            }
            body.len()
        });
    }
    let mut max = 0;
    while let Some(result) = requests.join_next().await {
        max = max.max(result?);
    }
    wait_for("unrefreshed snapshot expires", || {
        view.snapshot().authority == Check::Unknown
    })
    .await;
    assert_eq!(get("/ready").await.0, 503);
    let (code, body) = get("/metrics").await;
    assert_eq!(code, 200);
    assert!(body.contains("check=\"authority\",state=\"Unknown\""));
    assert!(!body.contains("apply_gap_entries") && !body.contains("oldest_due_age"));
    assert_eq!(before, (group.total_samples(), stamps(&group)));
    println!(
        "operator: ready -> loss (live) -> fresh ready -> expired; 120 concurrent requests, max {max} bytes, no owner samples or stamps"
    );
    export.abort();
    assert!(export.await.unwrap_err().is_cancelled());
    retire.request();
    tcp_task.await?;
    stop_broker(broker).await;
    group.finish().await;
    Ok(())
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
    assert_eq!(first.storage, Check::Ready);
    assert_eq!(first.clock, Check::Ready);
    for check in [
        first.trust,
        first.timers,
        first.reads,
        first.writes,
        first.maintenance,
        first.ready,
    ] {
        assert_eq!(check, Check::Unknown);
    }
    assert_eq!(stamps(&group), 0);
    assert!(group.clocks[0].samples() > 0);
    assert_eq!(group.clocks[2].samples(), 0);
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
    assert_eq!(view.snapshot().storage, Check::Unknown);
    assert_eq!(view.snapshot().clock, Check::Unknown);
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
    assert_eq!(view.snapshot().storage, Check::Unknown);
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
    assert_eq!(stale.clock, Check::Unknown);
    assert_eq!(stale.timers, Check::Unknown);
    let (new, task) = supervise(&router, &ShutdownTrigger::default());
    applied(&new).await;
    stop_sampling(task).await;
    group.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primary_gate_checks_the_refused_floor_without_stamping_or_blocking_reads() -> TestResult {
    let group = ReplicatedCluster::start(1_000, 300).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(2);
    let broker = Broker::spawn_replicated(router.clone(), Handle::current());
    let handle = broker.handle();
    let ns = router.namespace().clone();
    let create = || CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let queue = EntityPath::new("orders")?;
    handle.submit(ns.clone(), queue.clone(), create()).await?;
    group.clocks[0].set(5_000);
    assert!(matches!(
        handle.submit(ns.clone(), queue.clone(), create()).await,
        Err(SubmitError::Propose(ProposeError::Broker(_)))
    ));
    let last = group.replicas[0].driver_status().observed_last;
    group.clocks[2].set(99_000);
    group.clocks[0].set(4_500);
    let amqp = AmqpListener::new(broker.handle(), ns.clone())
        .into_tcp_service(TcpListener::bind("127.0.0.1:0").await?);
    let observer = Observer::local(
        router.clone(),
        ShutdownTrigger::default(),
        DEFAULT_SWEEP_INTERVAL,
    )
    .with_listeners(&amqp, None);
    let view = observer.view();
    let task = tokio::spawn(observer.run());
    applied(&view).await;
    assert_eq!(
        view.snapshot().barrier.unwrap().clock,
        Some(Timestamp::from_millis(5_000))
    );
    assert_eq!(stamps(&group), 2);
    group.clocks[0].set(4_499);
    wait_for("active owner clock regressed", || {
        view.snapshot().clock == Check::Unready
    })
    .await;
    let s = view.snapshot();
    assert_eq!(
        (s.authority, s.applied, s.caught_up),
        (Check::Ready, Check::Ready, Check::Ready)
    );
    assert_eq!((s.writes, s.maintenance), (Check::Unready, Check::Unready));
    assert_eq!(s.reads, Check::Ready);
    router
        .read(
            &ns,
            ReadQuery::LastAppliedTime,
            Instant::now() + Duration::from_secs(2),
        )
        .await?;
    assert_eq!(stamps(&group), 2);
    assert!(matches!(handle.submit(ns, queue, create()).await,
        Err(SubmitError::Propose(ProposeError::Primary(PrimaryError::ClockRegression {floor, ..})))
            if floor == Timestamp::from_millis(5_000)));
    assert_eq!(group.replicas[0].driver_status().observed_last, last);
    group.clocks[0].set(5_000);
    wait_for("fresh recovered owner clock", || {
        view.snapshot().writes == Check::Ready
    })
    .await;
    assert_eq!(stamps(&group), 3);
    assert_eq!(group.clocks[2].samples(), 0);
    stop_sampling(task).await;
    stop_broker(broker).await;
    group.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timer_pages_require_covered_work_and_a_resolved_primary_frontier() -> TestResult {
    use server::{TimerWorker, observability::TimerFamily};
    let group = ReplicatedCluster::start(1_000, 300).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(2);
    let broker = Broker::spawn_replicated(router.clone(), Handle::current());
    let observer = Observer::local(
        router.clone(),
        ShutdownTrigger::default(),
        Duration::from_secs(10),
    );
    let handle = observer.timer_handle(broker.handle());
    let ns = router.namespace().clone();
    for name in ["a", "b"] {
        handle
            .submit(
                ns.clone(),
                EntityPath::new(name)?,
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )
            .await?;
    }
    let queue = EntityPath::new("orders")?;
    handle
        .submit(
            ns.clone(),
            queue.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await?;
    let mut send = send_command("due");
    if let CommandKind::Send {
        scheduled_enqueue_at,
        ..
    } = &mut send
    {
        *scheduled_enqueue_at = Some(Timestamp::from_millis(2_000));
    }
    handle.submit(ns, queue, send).await?;
    group.clocks[0].set(30_000);
    let view = observer.view();
    let mut supervisor = std::pin::pin!(observer.run());
    let activation = TimerFamily::QueueActivation as usize;
    tokio::select! {
        never = &mut supervisor => match never {},
        () = wait_for("known overdue queue", || view.snapshot().families[activation].oldest_due_age.is_some()) => {}
    }
    let overdue = view.snapshot().families[activation];
    assert_eq!(overdue.oldest_due_age, Some(Duration::from_secs(28)));
    assert_eq!(overdue.check, Check::Unready);
    let observed = view.clone();
    tokio::task::spawn_blocking(move || {
        let worker = TimerWorker::with_bounds(&handle, 1, 1, 1);
        let first = worker.sweep_once().unwrap();
        assert_eq!(first.topics_swept, 1);
        assert_eq!(
            observed.snapshot().families[TimerFamily::TopicHistory as usize].check,
            Check::Unknown
        );
        let second = worker.sweep_once().unwrap();
        assert_eq!(first.scheduled_activated + second.scheduled_activated, 1);
        assert_eq!(first.commands_failed + second.commands_failed, 0);
    })
    .await?;
    tokio::select! {
        never = &mut supervisor => match never {},
        () = wait_for("complete cycle and owner-confirmed drain", || view.snapshot().timers == Check::Ready) => {}
    }
    for family in view.snapshot().families {
        assert!(
            family.frontier_known && family.coverage_age.is_some() && family.progress_age.is_some()
        );
        assert_eq!(family.oldest_due_age, None);
    }
    stop_broker(broker).await;
    group.finish().await;
    Ok(())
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
    assert_eq!(stamps(&group), 2);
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
    assert_eq!(stamps(&group), 0);
    stop_sampling(task).await;
    group.replicas[0].retire();
    assert_eq!(view.snapshot().authority, Check::Unready);
    assert_eq!(view.snapshot().storage, Check::Unready);
    group.finish().await;
}

#[cfg(feature = "workload-tls")]
#[path = "../workload/mod.rs"]
mod workload;

#[cfg(feature = "workload-tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn certificate_only_manage_and_explicit_denial_share_a_healthy_listener() -> workload::Result
{
    let group = ReplicatedCluster::start(1_000, 300).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(1);
    let broker = Broker::spawn_replicated(router.clone(), Handle::current());
    let namespace = NamespaceName::new("tenant")?;
    let f = workload::Fixture::new();
    let config = AdminTlsConfig::workload(
        f.endpoint(f.policy(&[&f.old], false, 60), b"h2"),
        None,
        ResourceScope::parse(workload::ROOT)?,
    )
    .unwrap();
    let mut admin = AdminListenerService::new(
        TcpListener::bind("127.0.0.1:0").await?,
        config,
        broker.handle(),
        namespace.clone(),
        WAIT,
    );
    let address = admin.local_addr()?;
    let retire = admin.retirement_handle();
    let mut amqp = AmqpListener::new(broker.handle(), namespace)
        .into_tcp_service(TcpListener::bind("127.0.0.1:0").await?);
    let stop = amqp.retirement_handle();
    let observer = Observer::local(router, ShutdownTrigger::default(), DEFAULT_SWEEP_INTERVAL)
        .with_listeners(&amqp, Some(&admin));
    let timer_handle = observer.timer_handle(broker.handle());
    let view = observer.view();
    let admin_task = tokio::spawn(async move {
        admin.serve().await;
        admin.finish().await;
        assert!(admin.take_failure().is_none());
    });
    let amqp_task = tokio::spawn(async move {
        amqp.serve().await;
        amqp.finish().await;
        assert!(matches!(
            amqp.take_exit(),
            Some(AmqpListenerExit::Complete(Ok(())))
        ));
    });
    let task = tokio::spawn(observer.run());
    wait_for("authorized listener and fresh owner", || {
        view.snapshot().reads == Check::Ready
    })
    .await;
    let mut manager = f.rpc(address, Some(&f.manager)).await?;
    manager
        .create_entity(tonic::Request::new(wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "scheduled".into(),
            kind: wire::EntityKind::Queue as i32,
            ..Default::default()
        }))
        .await?;
    let ns = NamespaceName::new("tenant")?;
    let queue = EntityPath::new("scheduled")?;
    let mut send = send_command("future");
    if let CommandKind::Send {
        scheduled_enqueue_at,
        ..
    } = &mut send
    {
        *scheduled_enqueue_at = Some(Timestamp::from_millis(2_000));
    }
    broker
        .handle()
        .submit(ns.clone(), queue.clone(), send)
        .await?;
    assert!(
        broker
            .handle()
            .ready_sequences(ns.clone(), queue.clone(), 1)
            .await?
            .is_empty()
    );
    group.clocks[0].set(2_000);
    let timer = TimerThread::spawn(timer_handle, DEFAULT_SWEEP_INTERVAL)?;
    wait_for(
        "all seven timer families confirmed through the serving observer",
        || view.snapshot().ready == Check::Ready,
    )
    .await;
    timer.stop().await;
    assert_eq!(
        broker.handle().ready_sequences(ns, queue, 1).await?.len(),
        1
    );
    println!(
        "ordinary follower: authenticated create, hidden schedule, one activation, consistent read; {:?}",
        view.snapshot()
    );
    manager.list_entities(tonic::Request::new(list())).await?;
    let mut denied = tonic::Request::new(list());
    denied
        .metadata_mut()
        .insert("authorization", "Bearer invalid".parse()?);
    assert_eq!(
        manager.list_entities(denied).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    manager.list_entities(tonic::Request::new(list())).await?;
    drop(manager);
    assert_eq!(view.snapshot().trust, Check::Ready);
    stop_sampling(task).await;
    retire.request();
    let snapshot = view.snapshot();
    assert!(snapshot.live);
    assert_eq!(snapshot.trust, Check::Unready);
    assert_eq!(snapshot.reads, Check::Unready);
    stop.request();
    timeout(WAIT, admin_task).await??;
    timeout(WAIT, amqp_task).await??;
    stop_broker(broker).await;
    group.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_tls_identity_requires_a_fresh_listener_and_barrier() -> TestResult {
    let group = ReplicatedCluster::with_limits(1_000, 300, 1).await;
    group.wait_for_leader(0).await;
    let router = group.forward_router(1);
    let broker = Broker::spawn_replicated(router.clone(), Handle::current());
    let mut previous: Option<View> = None;
    for expired in [true, false] {
        let key = rcgen::KeyPair::generate()?;
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()])?;
        if expired {
            params.not_after = rcgen::date_time_ymd(2001, 1, 1);
        }
        let cert = params.self_signed(&key)?;
        let identity = protocol_amqp::ServerIdentity::new(
            cert.pem().as_bytes(),
            key.serialize_pem().as_bytes(),
        )?;
        let mut service = AmqpListener::new(broker.handle(), NamespaceName::new("tenant")?)
            .with_server_identity(identity)
            .into_tcp_service(TcpListener::bind("127.0.0.1:0").await?);
        let stop = service.retirement_handle();
        let observer = Observer::local(
            router.clone(),
            ShutdownTrigger::default(),
            DEFAULT_SWEEP_INTERVAL,
        )
        .with_listeners(&service, None);
        let view = observer.view();
        assert_eq!(view.snapshot().storage, Check::Unknown);
        let serving = tokio::spawn(async move {
            service.serve().await;
            service.finish().await;
            assert!(matches!(
                service.take_exit(),
                Some(AmqpListenerExit::Complete(Ok(())))
            ));
        });
        let task = tokio::spawn(observer.run());
        applied(&view).await;
        let snapshot = view.snapshot();
        assert!(snapshot.live);
        assert_eq!(snapshot.storage, Check::Ready);
        assert_eq!(
            snapshot.trust,
            if expired {
                Check::Unready
            } else {
                Check::Ready
            }
        );
        assert_eq!(snapshot.reads, snapshot.trust);
        if let Some(old) = previous {
            assert_eq!(old.snapshot().trust, Check::Unready);
        }
        stop_sampling(task).await;
        stop.request();
        assert_eq!(view.snapshot().trust, Check::Unready);
        timeout(WAIT, serving).await??;
        previous = Some(view);
    }
    stop_broker(broker).await;
    group.finish().await;
    Ok(())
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
    assert_eq!(stamps(&group), 0);
    stop_sampling(task).await;
    group.finish().await;
}
