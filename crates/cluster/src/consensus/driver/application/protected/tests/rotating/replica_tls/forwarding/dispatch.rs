use super::*;
use crate::consensus::driver::primary::{
    MAX_READY_SEQUENCES, PrimaryClock, PrimaryError, PrimaryRouter, ReadQuery, ReadValue,
};
use domain::{BrokerError, LockToken, MessageContent, NamespaceName, ReceiveMode};
use forward::dispatch::{self as route, Frame};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::oneshot;

mod paired;
mod rolling;
mod withdrawal;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

// Pause only the driver borrower, leaving the authenticated service running.
type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

struct Node {
    control: Control,
    raft: JoinSet<ProtectedRaftPeer>,
    service: JoinSet<forward::Report>,
    stop: Option<oneshot::Sender<()>>,
    pause: Option<oneshot::Sender<Pause>>,
}

impl Node {
    fn launch((mut peer, mut service, control): forward::Owner) -> Self {
        let mut raft = JoinSet::new();
        let (pause, paused) = oneshot::channel::<Pause>();
        raft.spawn(async move {
            let report = tokio::select! {
                result = peer.run() => result,
                request = paused => {
                    let (ack, resume) = request.unwrap();
                    ack.send(()).unwrap();
                    resume.await.unwrap();
                    peer.run().await
                }
            };
            assert_eq!((report.panics, report.cancelled), (0, 0));
            assert!(peer.error().is_none(), "{:?}", peer.error());
            peer
        });
        let (stop, stopped) = oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            tokio::select! {
                result = service.serve() => panic!("unexpected stop: {result:?}"),
                _ = stopped => service.finish().await,
            }
        });
        Self {
            control,
            raft,
            service: tasks,
            stop: Some(stop),
            pause: Some(pause),
        }
    }

    async fn disconnect(&mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).unwrap();
            let report = self.service.join_next().await.unwrap().unwrap();
            assert_eq!(report.panicked, 0);
            assert_eq!(self.control.free(), 4);
        }
    }

    async fn finish(mut self) -> ProtectedRaftPeer {
        self.disconnect().await;
        self.control.retire();
        let peer = self.raft.join_next().await.unwrap().unwrap();
        assert!(self.control.driver_status().finished);
        let status = self.control.status();
        assert_eq!((status.originals, status.original_bytes), (0, 0));
        peer
    }
}

async fn elected(nodes: &[Node], after: u64) -> usize {
    election(&nodes.iter().map(|n| &n.control).collect::<Vec<_>>(), after).await
}

async fn election(controls: &[&Control], after: u64) -> usize {
    let leader = || {
        controls.iter().position(|c| {
            c.driver_status().role == Role::Leader
                && c.status().applied_raft > after
                && controls
                    .iter()
                    .all(|other| other.driver_status().leader_id == c.id())
        })
    };
    eventually(|| leader().is_some()).await;
    leader().unwrap()
}

fn handoffs(control: &Control) -> usize {
    control.proof.handoffs.load(Ordering::Acquire)
}

fn ready(f: &Fixture) -> ReadQuery {
    ReadQuery::ReadySequences {
        entity: f.entity.clone(),
        limit: 4,
    }
}

async fn verify(router: &PrimaryRouter, f: &Fixture, expected: &[u64], floor: u64) {
    let result = router
        .read(router.namespace(), ready(f), deadline())
        .await
        .unwrap();
    assert!(result.applied_index >= result.read_index && result.read_index >= floor);
    assert_eq!(
        result.value,
        ReadValue::ReadySequences(expected.iter().copied().map(SequenceNumber::new).collect())
    );
}

fn text(group: bool, at: Option<u64>) -> CommandKind {
    CommandKind::SendContent {
        content: MessageContent::AmqpTextIds(content::transfer(group, at)),
    }
}

async fn boundaries(
    f: &Fixture,
    router: &PrimaryRouter,
    source: &Control,
    leader: &Control,
    binding: &EntityBinding,
) {
    let before = leader.driver_status().observed_last;
    let ordinal = leader.status().applied_ordinal;
    let sent = handoffs(source);
    let submitted = leader.proof.submissions.load(Ordering::Acquire);
    let foreign = EntityPath::new("elsewhere").unwrap();
    let other = NamespaceName::new("other").unwrap();
    let ns = router.namespace();
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let invalid = [
        ReadQuery::BindEntity(foreign.clone()),
        ReadQuery::ReadySequences {
            entity: f.entity.clone(),
            limit: MAX_READY_SEQUENCES + 1,
        },
        ReadQuery::ReadySequences {
            entity: foreign.clone(),
            limit: 1,
        },
        ReadQuery::AdminEntity(f.entity.clone()),
        ReadQuery::LastAppliedTime,
        ReadQuery::NamespacePolicy,
    ];
    for query in &invalid {
        assert_eq!(
            router
                .read(ns, query.clone(), deadline())
                .await
                .unwrap_err(),
            PrimaryError::InvalidRead
        );
    }
    assert_eq!(
        router.read(&other, ready(f), deadline()).await.unwrap_err(),
        PrimaryError::WrongNamespace
    );
    router.assert_observe_rejected_at_ingress(deadline()).await;
    assert!(router.observe_barrier(deadline()).await.is_err());
    assert!(
        router
            .read_maintenance(ns, ready(f), deadline())
            .await
            .is_err()
    );
    assert!(
        router
            .propose(&other, f.entity.clone(), create.clone(), deadline())
            .await
            .is_err()
    );
    assert!(
        router
            .propose(ns, foreign.clone(), create.clone(), deadline())
            .await
            .is_err()
    );
    let unbound = [
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..Default::default()
            },
        },
        text(false, None),
        CommandKind::Complete {
            sequence: SequenceNumber::new(1),
            lock_token: LockToken::new(1),
        },
        CommandKind::ExpireLocks,
    ];
    let unsupported = [
        CommandKind::Send {
            message_id: "plain".into(),
            body: vec![1],
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
        CommandKind::AcceptSession {
            session_id: Some(SessionId::new(SESSION).unwrap()),
            lock_duration_millis: None,
        },
        CommandKind::ActivateScheduled,
        text(false, Some(500)),
        CommandKind::Receive {
            mode: ReceiveMode::ReceiveAndDelete,
            lock_duration_millis: None,
            session: None,
        },
    ];
    for kind in &unbound {
        assert!(
            router
                .propose(ns, f.entity.clone(), kind.clone(), deadline())
                .await
                .is_err()
        );
    }
    for kind in &unsupported {
        assert!(
            router
                .propose_bound(binding.clone(), kind.clone(), deadline())
                .await
                .is_err()
        );
    }
    let machine = domain::StateMachine::new(storage::MemoryStore::default());
    machine
        .apply(&f.command(
            1,
            CommandKind::CreateTopic {
                config: Default::default(),
            },
        ))
        .unwrap();
    let topic = machine.bind_entity(ns, &f.entity).unwrap();
    assert!(
        router
            .propose_bound(topic.clone(), text(false, None), deadline())
            .await
            .is_err()
    );
    assert_eq!(handoffs(source), sent);

    let peer = leader.id();
    source.assert_remote_refusal(peer, Frame::Observe).await;
    for query in invalid {
        source.assert_remote_refusal(peer, Frame::Read(query)).await;
    }
    let frames = [
        Command::new(
            other,
            f.entity.clone(),
            Timestamp::UNIX_EPOCH,
            create.clone(),
        ),
        Command::new(ns.clone(), foreign, Timestamp::UNIX_EPOCH, create.clone()),
    ]
    .map(|command| DurableProposal::unbound(command).encode().unwrap());
    for bytes in frames
        .into_iter()
        .chain([
            f.proposal(42, create),
            bound(f, &topic, 0, text(false, None)),
        ])
        .chain(unbound.map(|kind| f.proposal(0, kind)))
        .chain(unsupported.map(|kind| bound(f, binding, 0, kind)))
    {
        source
            .assert_remote_refusal(peer, Frame::Mutation(bytes))
            .await;
    }
    assert_eq!(
        leader.proof.refused.load(Ordering::Acquire),
        handoffs(source) - sent
    );
    assert_eq!(leader.proof.submissions.load(Ordering::Acquire), submitted);
    assert_eq!(leader.driver_status().observed_last, before);
    assert_eq!(leader.status().applied_ordinal, ordinal);
    assert!(!leader.status().retired);
}

async fn cancel_before_admission(
    leader: &mut Node,
    source: &Control,
    router: &PrimaryRouter,
    binding: &EntityBinding,
) {
    let before = leader.control.driver_status().observed_last;
    let (ack, paused) = oneshot::channel();
    let (resume, wait) = oneshot::channel();
    leader.pause.take().unwrap().send((ack, wait)).unwrap();
    paused.await.unwrap();
    tokio::select! {
        result = router.propose_bound(binding.clone(), text(false, None), deadline()) => panic!("unexpected admission: {result:?}"),
        _ = eventually(|| leader.control.status().originals == 1) => (),
    }
    eventually(|| leader.control.proof.cancelled.load(Ordering::Acquire) == 1).await;
    assert_eq!(source.free(), 4);
    resume.send(()).unwrap();
    eventually(|| leader.control.status().originals == 0).await;
    assert_eq!(leader.control.driver_status().observed_last, before);
}

#[tokio::test]
async fn enabled_dispatch_counts_peer_checks_separately_from_truncated_requests() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let [a, mut b, c] = route::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(|i| links.input(raft.input(&f, i, &ops[i]), i)),
        array::from_fn(|_| PrimaryClock::new(|| Timestamp::UNIX_EPOCH, 0)),
    )
    .await
    .unwrap();
    let _router = route::router([&a.2, &b.2, &c.2]).unwrap();
    let peer = b.2.id();
    timeout(WAIT, async {
        for case in 0..4 {
            tokio::select! {
                result = b.1.serve() => panic!("unexpected stop: {result:?}"),
                () = async {
                    match case {
                        0 => a.2.check_peer(peer, deadline()).await.unwrap(),
                        1 | 2 => {
                            let (mut io, _slot) = a.2.connect_live(peer, deadline()).await.unwrap();
                            if case == 1 {
                                io.write_all(&[0; 7]).await.unwrap();
                            } else {
                                io.write_u64(1_000_000_000).await.unwrap();
                                io.write_u32(0).await.unwrap(); // Invalid frame length.
                            }
                            io.flush().await.unwrap();
                        }
                        _ => inbound(&links, 0, a.2.mismatches(peer)[0][0], None).await,
                    }
                } => (),
            }
            // Let each actual connection finish before teardown can cancel it.
            let report = b.1.join_pending().await;
            assert_eq!(
                (report.joined, report.refused, report.panicked),
                (case + 1, case, 0)
            );
            assert_eq!(handoffs(&a.2), 0);
            assert_eq!(a.2.free(), 4);
            assert_eq!(b.2.proof.submissions.load(Ordering::Acquire), 0);
        }
    })
    .await
    .unwrap();
    drain([a, b, c]).await;
    links.released();
}

#[tokio::test]
async fn protected_dispatch_crosses_tls_once_and_recovers_the_retained_effect() {
    timeout(WAIT, exercise())
        .await
        .expect("protected dispatch timed out");
}

async fn exercise() {
    let (f, mut raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let mut links = Links::new(&f, &raft);
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let counts: [Arc<AtomicU64>; 3] = array::from_fn(|_| Arc::default());
    let clock = |i: usize| {
        PrimaryClock::new(move || Timestamp::from_millis(100 + i as u64), 5)
            .with_stamp_counter(counts[i].clone())
    };
    let ids = [0, 1, 2];
    let owners = route::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        ids.map(input),
        ids.map(clock),
    )
    .await
    .unwrap();
    let mut nodes = Vec::from(owners.map(Node::launch));
    let first = elected(&nodes, 0).await;
    let mut leader = nodes.remove(first);
    let old = leader.control.clone();
    let a = nodes[0].control.clone();
    let b = nodes[1].control.clone();
    assert!(route::router([&a, &a, &old]).is_err());
    let router = route::router([&a, &b, &old]).unwrap();
    let alternate = route::router([&b, &a, &old]).unwrap();
    let ns = f.identity.namespace();
    a.check_peer(old.id(), deadline()).await.unwrap();
    assert_eq!(handoffs(&a), 0);
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let created = router
        .propose(ns, f.entity.clone(), create, deadline())
        .await
        .unwrap();
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    let bind = || ReadQuery::BindEntity(f.entity.clone());
    let ReadValue::Binding(binding) = router.read(ns, bind(), deadline()).await.unwrap().value
    else {
        panic!("missing binding")
    };
    assert_eq!(handoffs(&a), 2);
    assert_eq!(old.proof.submissions.load(Ordering::Acquire), 2);
    a.assert_no_second_hop(b.id(), ready(&f)).await;
    assert_eq!(handoffs(&b), 0);
    assert_eq!(b.proof.submissions.load(Ordering::Acquire), 0);
    assert_eq!(old.proof.submissions.load(Ordering::Acquire), 2);
    let before = handoffs(&a);
    assert_eq!(
        router
            .read(ns, ready(&f), Instant::now())
            .await
            .unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(handoffs(&a), before);
    boundaries(&f, &router, &a, &old, &binding).await;
    cancel_before_admission(&mut leader, &a, &router, &binding).await;
    let submit = |kind| router.propose_bound(binding.clone(), kind, deadline());
    let one = submit(text(false, None)).await.unwrap();
    let grouped = submit(text(true, None)).await.unwrap();
    assert_eq!(
        grouped.outcome,
        IndexedApplyOutcome::Refused(BrokerError::SessionNotSupported)
    );
    verify(&router, &f, &[1], grouped.raft_index).await;
    let two = submit(CommandKind::SendContent {
        content: MessageContent::AmqpQueueGroupId(content::transfer(true, None)),
    })
    .await
    .unwrap();
    for (result, number) in [(&one, 1), (&two, 2)] {
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent {
                sequence: SequenceNumber::new(number)
            })
        );
    }
    verify(&router, &f, &[1, 2], two.raft_index).await;
    let lock = submit(CommandKind::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: Some(60_000),
        session: None,
    })
    .await
    .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = &lock.outcome
    else {
        panic!("missing delivery")
    };
    let sequence = delivery.sequence;
    assert_eq!(sequence, SequenceNumber::new(1));
    let token = delivery.lock.as_ref().unwrap().token;
    let stale = submit(CommandKind::Complete {
        sequence,
        lock_token: LockToken::new(token.as_u64() + 1),
    })
    .await
    .unwrap();
    assert_eq!(
        stale.outcome,
        IndexedApplyOutcome::Refused(BrokerError::LockTokenMismatch { sequence })
    );
    for (offset, result) in [&one, &grouped, &two, &lock, &stale]
        .into_iter()
        .enumerate()
    {
        assert_eq!(result.raft_index, created.raft_index + 1 + offset as u64);
        assert_eq!(
            result.application_ordinal,
            created.application_ordinal + 1 + offset as u64
        );
    }
    verify(&router, &f, &[2], stale.raft_index).await;
    let sent = handoffs(&a);
    old.proof.lose_reply.store(true, Ordering::Release);
    assert_eq!(
        submit(text(false, None)).await.unwrap_err(),
        PrimaryError::Unknown
    );
    assert_eq!(handoffs(&a), sent + 1);
    assert!(!old.proof.lose_reply.load(Ordering::Acquire));
    let index = stale.raft_index + 1;
    verify(&router, &f, &[2, 3], index).await;
    eventually(|| [&a, &b].iter().all(|c| c.status().applied_raft >= index)).await;
    assert_eq!(old.status().applied_ordinal, stale.application_ordinal + 1);
    for (i, count) in counts.iter().enumerate() {
        assert_eq!(
            count.load(Ordering::Acquire),
            if i == first { 7 } else { 0 }
        );
    }

    leader.disconnect().await;
    assert!(route::router([&a, &b, &old]).is_err());
    assert_eq!(
        router.read(ns, ready(&f), deadline()).await.unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(
        submit(text(false, None)).await.unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(old.driver_status().observed_last, index);
    assert_eq!(old.driver_status().role, Role::Leader);
    drop(leader.finish().await);

    let next = elected(&nodes, index).await;
    let leader = nodes.remove(next);
    let follower = nodes.pop().unwrap();
    let (remote, local) = if next == 0 {
        (&alternate, &router)
    } else {
        (&router, &alternate)
    };
    let sent = handoffs(&follower.control);
    let settled = remote
        .propose_bound(
            binding.clone(),
            CommandKind::Complete {
                sequence,
                lock_token: token,
            },
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        settled.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    assert_eq!(settled.application_ordinal, stale.application_ordinal + 2);
    assert!(settled.term > stale.term);
    verify(remote, &f, &[2, 3], settled.raft_index).await;
    assert_eq!(handoffs(&follower.control), sent + 2);
    eventually(|| follower.control.status().applied_raft >= settled.raft_index).await;
    drop(follower.finish().await);
    let short = || Instant::now() + Duration::from_millis(200);
    assert_eq!(
        local.read(ns, ready(&f), short()).await.unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(
        local
            .propose_bound(binding.clone(), text(false, None), short())
            .await
            .unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(
        leader.control.driver_status().observed_last,
        settled.raft_index
    );
    drop(leader.finish().await);
    links.released();

    let mut survivors = ids.to_vec();
    survivors.remove(first);
    let survivors: [usize; 2] = survivors.try_into().unwrap();
    // Keep the leases, but require both attempts to bind the original sites.
    raft.sockets = None;
    links.keys.sockets = None;
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let restart = || {
        route::restart(
            raft.placement.clone(),
            f.entity.clone(),
            links.addresses,
            survivors.map(input),
            survivors.map(clock),
        )
    };
    withdrawal::before_routed_rejoin(
        restart().await.unwrap(),
        input(first),
        clock(first),
        &links.keys.server[survivors[1]],
    )
    .await;
    links.released();
    drop(
        f.identity
            .voters()
            .each_ref()
            .map(|v| Links::rebind(v.endpoint)),
    );

    let pair = restart().await.unwrap();
    let [x, y] = pair.map(paired::Running::launch);
    assert!(route::router([&x.control, &y.control, &old]).is_err());
    assert!(route::router([&x.control, &y.control, &x.control]).is_err());
    let z = route::rejoin([&x.control, &y.control], input(first), clock(first))
        .await
        .unwrap();
    let mut nodes = [x, y, paired::Running::launch(z)];
    let current = election(&nodes.each_ref().map(|n| &n.control), settled.raft_index).await;
    nodes.swap(2, current);
    // Exercise the returning endpoint in either direction.
    if current != 2 {
        nodes.swap(0, current);
    }
    let [source, other, dest] = nodes.each_ref().map(|n| &n.control);
    let reopened = route::router([source, other, dest]).unwrap();
    assert_eq!(
        reopened.read(ns, bind(), deadline()).await.unwrap().value,
        ReadValue::Binding(binding.clone())
    );
    verify(&reopened, &f, &[2, 3], settled.raft_index).await;
    assert_eq!(handoffs(source), 2);
    eventually(|| {
        nodes
            .iter()
            .all(|n| n.control.status().applied_raft >= settled.raft_index)
    })
    .await;
    let original = bound(&f, &binding, 100 + first as u64, text(false, None));
    for node in nodes {
        assert_eq!(
            node.control.status().applied_ordinal,
            settled.application_ordinal
        );
        let peer = node.finish().await;
        let store = open_f2(&f, &peer);
        let entry = store.read_entries(index, 1).unwrap().pop().unwrap();
        assert_eq!(entry.data.as_ref(), original.as_slice());
        let key = crate::journal::entry_key(stale.application_ordinal + 1);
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
