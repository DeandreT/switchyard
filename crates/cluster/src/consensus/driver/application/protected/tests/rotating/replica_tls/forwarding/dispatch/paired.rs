use super::*;
use forward::paired::{Exit, Joined, Stage, Voter};

pub(super) struct Running {
    pub(super) control: Control,
    task: JoinSet<Voter>,
    take: oneshot::Sender<()>,
}

impl Running {
    pub(super) fn launch(owner: forward::Owner) -> Self {
        let mut voter = Voter::new(owner).unwrap_or_else(|_| panic!("mismatched owners"));
        let control = voter.control().clone();
        let (take, request) = oneshot::channel();
        let mut task = JoinSet::new();
        task.spawn(async move {
            tokio::select! {
                report = voter.run() => panic!("unexpected exit: {report:?}"),
                result = request => result.unwrap(),
            }
            voter
        });
        Self {
            control,
            task,
            take,
        }
    }

    async fn take(mut self) -> Voter {
        self.take.send(()).unwrap();
        self.task.join_next().await.unwrap().unwrap()
    }

    pub(super) async fn finish(self) -> ProtectedRaftPeer {
        let mut voter = self.take().await;
        let report = voter.shutdown(deadline()).await.unwrap();
        assert!(matches!(voter.exit(), Some(Exit::Requested)));
        terminal(voter, report).await
    }
}

async fn terminal(mut voter: Voter, report: Joined) -> ProtectedRaftPeer {
    assert_eq!(voter.join().await, report);
    assert_eq!(report.forwarding.panicked, 0);
    assert_eq!((report.raft.panics, report.raft.cancelled), (0, 0));
    assert!(voter.error().is_none(), "{:?}", voter.error());
    let control = voter.control();
    assert!(control.driver_status().finished);
    assert_eq!(control.free(), 4);
    let status = control.status();
    assert!(status.retired);
    assert_eq!((status.originals, status.original_bytes), (0, 0));
    voter.into_peer()
}

#[tokio::test(flavor = "current_thread")]
async fn local_original_drains_before_interruptible_raft_join() {
    timeout(WAIT, async {
        let (f, raft, keys) = setup();
        let ops = keys.each_ref().map(FixtureKeyOperations);
        let links = Links::new(&f, &raft);
        let owners = route::bootstrap(
            raft.placement.clone(),
            f.entity.clone(),
            links.addresses,
            [0, 1, 2].map(|i| links.input(raft.input(&f, i, &ops[i]), i)),
            array::from_fn(|_| PrimaryClock::new(|| Timestamp::UNIX_EPOCH, 0)),
        )
        .await
        .unwrap();
        let mut nodes = owners.map(Running::launch);
        let first = election(&nodes.each_ref().map(|n| &n.control), 0).await;
        nodes.swap(first, 2);
        let [a, b, leader] = nodes;
        let control = leader.control.clone();
        let local = route::router([&control, &a.control, &b.control]).unwrap();
        let mut voter = leader.take().await;
        let before = control.driver_status();
        let ordinal = control.status().applied_ordinal + 1;
        let until = deadline();
        let mut caller = Box::pin(local.propose(
            f.identity.namespace(),
            f.entity.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            until,
        ));
        // The owner is in hand, so the first poll can only enqueue the request.
        assert!(futures_util::poll!(&mut caller).is_pending());
        let queued = control.status();
        assert_eq!(queued.originals, 1);
        assert!(queued.original_bytes > 0);
        assert_eq!(queued.applied_ordinal + 1, ordinal);

        // Drive Raft during drain. Complete client TLS, but withhold the
        // protected preface so an accepted transport task still needs a join.
        let remote = raft.placement.voter(control.id()).unwrap();
        let mut idle = tokio::select! {
            biased;
            result = voter.shutdown(until) => panic!("lost local borrower: {result:?}"),
            io = async {
                let tcp = TcpStream::connect(f.identity.voters()[first].endpoint).await.unwrap();
                raft.client[(first + 1) % 3]
                    .connect_before(tcp, &remote.server_dns, &remote.principal, until)
                    .await.unwrap()
            } => io,
        };
        assert_eq!(voter.shutdown(Instant::now()).await, Err(Stage::Borrowers));
        assert!(matches!(voter.exit(), Some(Exit::Requested)));
        assert!(control.live().is_err());
        assert!(!control.driver_status().retired);
        let held = control.status();
        assert_eq!(
            (held.originals, held.original_bytes),
            (1, queued.original_bytes)
        );
        let result = tokio::select! {
            biased;
            report = voter.shutdown(until) => panic!("joined before delivery: {report:?}"),
            result = caller => result.unwrap(),
        };
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        );
        assert_eq!(result.term, before.term);
        assert_eq!(result.raft_index, before.observed_last + 1);
        assert_eq!(result.application_ordinal, ordinal);
        let applied = control.status();
        assert_eq!(
            (applied.applied_raft, applied.applied_ordinal),
            (result.raft_index, ordinal)
        );
        assert_eq!((applied.originals, applied.original_bytes), (0, 0));
        assert_eq!(control.proof.submissions.load(Ordering::Acquire), 1);
        assert_eq!(handoffs(&control), 0);

        // Retirement wakes the transport task. On this runtime it cannot run
        // inside this single poll; dropping the wait must retain both reports.
        assert!(
            futures_util::poll!(Box::pin(tokio::task::unconstrained(voter.join()))).is_pending()
        );
        assert_eq!(voter.shutdown(Instant::now()).await, Err(Stage::Raft));
        assert!(matches!(voter.exit(), Some(Exit::Requested)));
        let stopped = control.driver_status();
        assert!(stopped.retired && !stopped.finished);
        let report = voter.join().await;
        assert!(matches!(voter.exit(), Some(Exit::Requested)));
        assert_eq!(report.forwarding, forward::Report::default());
        let peer = terminal(voter, report).await;
        let transport = peer.0.transport_status();
        assert_eq!(transport.global, Default::default());
        assert_eq!(transport.dispatching, 0);
        assert_eq!(transport.started, report.raft.dispatched);
        assert_eq!(transport.report, report.raft);
        assert!(report.raft.joined > 0);
        no_bytes(&mut idle).await;
        drop(idle);
        drop(peer);
        drop(a.finish().await);
        drop(b.finish().await);
        links.released();
        let addresses = f.identity.voters().each_ref().map(|v| v.endpoint);
        drop(links);
        drop(raft);
        let _listeners = addresses.map(Links::rebind);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forwarding_exit_fences_the_paired_voter() {
    timeout(WAIT, unexpected(false)).await.unwrap();
}

#[tokio::test]
async fn raft_exit_fences_the_paired_voter() {
    timeout(WAIT, unexpected(true)).await.unwrap();
}

async fn unexpected(raft_exit: bool) {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let owners = route::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(|i| links.input(raft.input(&f, i, &ops[i]), i)),
        array::from_fn(|_| PrimaryClock::new(|| Timestamp::UNIX_EPOCH, 0)),
    )
    .await
    .unwrap();
    let mut nodes = owners.map(Running::launch);
    let first = election(&nodes.each_ref().map(|n| &n.control), 0).await;
    nodes.swap(first, 2);
    let [source, other, leader] = nodes;
    let old = leader.control.clone();
    let a = &source.control;
    let b = &other.control;
    let local = route::router([&old, a, b]).unwrap().clone();
    let remote = route::router([a, b, &old]).unwrap().clone();
    let ns = f.identity.namespace();
    let create = || CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    a.assert_remote_refusal(old.id(), Frame::Observe).await;
    remote
        .propose(ns, f.entity.clone(), create(), deadline())
        .await
        .unwrap();
    verify(&local, &f, &[], 0).await;
    let sent = handoffs(a);
    let submitted = old.proof.submissions.load(Ordering::Acquire);
    // Keep a real admitted outbound stream borrowed across the owner exit.
    let held = old.connect_live(b.id(), deadline()).await.unwrap();
    let mut voter = leader.take().await;
    if raft_exit {
        old.retire();
    } else {
        voter.disconnect();
    }
    tokio::select! {
        report = voter.run() => panic!("joined with outstanding borrower: {report:?}"),
        () = eventually(|| old.driver_status().finished) => (),
    }
    assert_eq!(
        voter
            .shutdown(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Stage::Borrowers)
    );
    assert!(matches!(
        (raft_exit, voter.exit()),
        (true, Some(Exit::Raft)) | (false, Some(Exit::Forwarding(Ok(()))))
    ));
    assert_eq!(old.free(), 3);
    assert!(route::router([a, b, &old]).is_err());
    assert!(matches!(
        old.check_peer(a.id(), deadline()).await,
        Err(TransportError::Retired)
    ));
    assert!(a.check_peer(old.id(), deadline()).await.is_err());
    for router in [&local, &remote] {
        assert_eq!(
            router
                .propose(ns, f.entity.clone(), create(), deadline())
                .await
                .unwrap_err(),
            PrimaryError::Unavailable
        );
    }
    assert_eq!(handoffs(a), sent);
    assert_eq!(old.proof.submissions.load(Ordering::Acquire), submitted);
    drop(held);
    let report = voter.join().await;
    assert_eq!(report.forwarding.joined, 2);
    drop(terminal(voter, report).await);
    drop(source.finish().await);
    drop(other.finish().await);
    links.released();
}

#[tokio::test]
async fn stalled_mutation_shutdown_returns_one_unknown() {
    timeout(WAIT, stalled(false)).await.unwrap();
}

#[tokio::test]
async fn stalled_mutation_survives_caller_cancellation() {
    timeout(WAIT, stalled(true)).await.unwrap();
}

async fn stalled(cancel: bool) {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let inputs = || [0, 1, 2].map(|i| links.input(raft.input(&f, i, &ops[i]), i));
    let clocks =
        || array::from_fn::<_, 3, _>(|_| PrimaryClock::new(|| Timestamp::from_millis(100), 0));
    let owners = route::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        inputs(),
        clocks(),
    )
    .await
    .unwrap();
    let mut nodes = owners.map(Running::launch);
    let first = election(&nodes.each_ref().map(|n| &n.control), 0).await;
    nodes.swap(first, 2);
    let [source, other, leader] = nodes;
    let dest = leader.control.clone();
    let a = source.control.clone();
    let router = route::router([&a, &other.control, &dest]).unwrap();
    let ns = f.identity.namespace();
    let created = router
        .propose(
            ns,
            f.entity.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            deadline(),
        )
        .await
        .unwrap();
    let ReadValue::Binding(binding) = router
        .read(ns, ReadQuery::BindEntity(f.entity.clone()), deadline())
        .await
        .unwrap()
        .value
    else {
        panic!("missing binding")
    };
    let index = created.raft_index + 1;
    let ordinal = created.application_ordinal + 1;
    let original = bound(&f, &binding, 100, text(false, None));
    dest.proof.stall_reply.store(true, Ordering::Release);
    let mut caller = Box::pin(router.propose_bound(binding, text(false, None), deadline()));
    tokio::select! {
        result = &mut caller => panic!("unstalled reply: {result:?}"),
        () = dest.proof.stalled.notified() => (),
    }
    eventually(|| {
        [&a, &other.control, &dest]
            .iter()
            .all(|c| c.status().applied_raft >= index)
    })
    .await;
    assert_eq!(a.free(), 3);
    assert_eq!(handoffs(&a), 3);
    assert_eq!(dest.proof.submissions.load(Ordering::Acquire), 3);
    let mut ingress = source.take().await;
    // Dropping this pending wait must leave the borrower and both owners
    // accounted for, with the stop fence already visible on the old router.
    assert!(futures_util::poll!(Box::pin(ingress.shutdown(deadline()))).is_pending());
    assert_eq!(
        ingress
            .shutdown(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Stage::Borrowers)
    );
    assert!(matches!(ingress.exit(), Some(Exit::Requested)));
    assert!(!a.driver_status().retired);
    assert_eq!(
        router.read(ns, ready(&f), deadline()).await.unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(a.free(), 3);
    // The destination still owns the stalled inbound exchange. Even a
    // deadline already reached must fence it without claiming a join.
    let mut destination = leader.take().await;
    assert_eq!(
        destination.shutdown(Instant::now()).await,
        Err(Stage::Forwarding)
    );
    assert!(!dest.driver_status().retired);
    assert!(dest.live().is_err());
    let report = destination.join().await;
    assert_eq!(report.forwarding.joined, 3);
    assert_eq!(report.forwarding.refused, 1);
    let leader = terminal(destination, report).await;
    if cancel {
        drop(caller);
    } else {
        assert_eq!(caller.await.unwrap_err(), PrimaryError::Unknown);
    }
    assert_eq!(a.free(), 4);
    assert_eq!(handoffs(&a), 3);
    let report = ingress.join().await;
    drop(terminal(ingress, report).await);
    let entry = open_f2(&f, &leader)
        .read_entries(index, 1)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(entry.data.as_ref(), original.as_slice());
    drop(leader);
    drop(other.finish().await);
    links.released();

    let owners = route::restart(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        inputs(),
        clocks(),
    )
    .await
    .unwrap();
    let mut nodes = owners.map(Running::launch);
    let current = election(&nodes.each_ref().map(|n| &n.control), index).await;
    nodes.swap(current, 2);
    let controls = nodes.each_ref().map(|n| &n.control);
    let reopened = route::router(controls).unwrap();
    verify(&reopened, &f, &[1], index).await;
    assert_eq!(handoffs(controls[0]), 1);
    for node in nodes {
        assert_eq!(node.control.status().applied_ordinal, ordinal);
        let peer = node.finish().await;
        let key = crate::journal::entry_key(ordinal);
        let row = peer.0.hub.readonly().get(&key).unwrap().unwrap();
        assert_eq!(
            crate::journal::decode_entry(&key, &row).unwrap().payload(),
            original.as_slice()
        );
    }
    links.released();
    let addresses = f.identity.voters().each_ref().map(|v| v.endpoint);
    drop(links);
    drop(raft);
    let _listeners = addresses.map(Links::rebind);
}
