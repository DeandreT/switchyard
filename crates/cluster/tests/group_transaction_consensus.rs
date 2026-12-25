//! Replicated fixed-group consensus tests for #537 / V17 placement-group
//! transactions over three distinct Fjall stores, real Raft peer TCP, and real
//! loopback forwarding (`ForwardOwner` / `PrimaryRouter`).

#![recursion_limit = "256"]

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use cluster::{
    CommittedReplay, Journal,
    consensus::{
        ConsensusError, ConsensusIdentity, ConsensusStore, FixedPlacement,
        PlacementResolutionError, RetainedLogLimits, Voter,
        driver::{
            DriverOptions, Role,
            application::ApplicationLimits,
            primary::{
                ForwardOwner, ForwardPlacement, PrimaryClock, PrimaryError, PrimaryOwner,
                PrimaryReplica, PrimaryRouter,
            },
        },
        raft::eraftpb::{Entry, EntryType},
    },
};
use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, DurableProposal, DurableProposalError,
    EntityBinding, EntityPath, IndexedApplyOutcome, LockToken, NamespaceName,
    PlacementGroupTransaction, PlacementTransactionOperation, QueueConfig, ReceiveMode,
    ReplicatedProposal, SequenceNumber, StateMachine, SubscriptionConfig, SubscriptionName,
    Timestamp, TopicConfig, TransactionOperationOutcome, TransactionPlacement, TransactionProposal,
    TransactionTargetRole, validate_transaction_amqp_bytes,
};
use storage::{
    ConsensusBackend, ConsensusFjallStore, ConsensusMemoryStore, MemoryStore, StateStore,
    WriteBatch,
};
use tokio::{
    sync::Notify,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(20);

fn deadline() -> Instant {
    Instant::now() + WAIT
}

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn queue() -> EntityPath {
    EntityPath::new("orders").unwrap()
}

fn other_queue() -> EntityPath {
    EntityPath::new("other").unwrap()
}

fn topic() -> EntityPath {
    EntityPath::new("events").unwrap()
}

fn sub_name() -> SubscriptionName {
    SubscriptionName::new("audit").unwrap()
}

/// Builds a canonical format-zero AMQP message containing a Properties section
/// (`message-id`) and a Data body section, verified by domain validation.
fn amqp_message(id: &str, body: &[u8]) -> Vec<u8> {
    let id_bytes = id.as_bytes();
    assert!(id_bytes.len() <= 200);
    assert!(body.len() <= 200);
    let mut out = Vec::with_capacity(16 + id_bytes.len() + body.len());
    // Properties section: descriptor 0x73, list8 (size = 1 + 2 + id_len, count = 1), str8(id)
    out.extend_from_slice(&[
        0x00,
        0x53,
        0x73,
        0xC0,
        u8::try_from(3 + id_bytes.len()).unwrap(),
        1,
        0xA1,
        u8::try_from(id_bytes.len()).unwrap(),
    ]);
    out.extend_from_slice(id_bytes);
    // Data section: descriptor 0x75, vbin8(body)
    out.extend_from_slice(&[0x00, 0x53, 0x75, 0xA0, u8::try_from(body.len()).unwrap()]);
    out.extend_from_slice(body);
    validate_transaction_amqp_bytes(&out).expect("minimal AMQP message must be valid");
    out
}

fn send_cmd(id: &str) -> CommandKind {
    CommandKind::Send {
        message_id: id.into(),
        body: b"seed".to_vec(),
        time_to_live_millis: None,
        session_id: None,
        scheduled_enqueue_at: None,
        envelope: None,
    }
}

#[derive(Clone)]
struct Clock {
    now: Arc<AtomicU64>,
    samples: Arc<AtomicU64>,
}

impl Clock {
    fn new(now: u64) -> Self {
        Self {
            now: Arc::new(AtomicU64::new(now)),
            samples: Arc::default(),
        }
    }

    fn primary(&self) -> PrimaryClock {
        let clock = self.clone();
        PrimaryClock::new(
            move || {
                clock.samples.fetch_add(1, Ordering::SeqCst);
                Timestamp::from_millis(clock.now.load(Ordering::SeqCst))
            },
            500,
        )
    }

    fn set(&self, now: u64) {
        self.now.store(now, Ordering::SeqCst);
    }

    fn samples(&self) -> u64 {
        self.samples.load(Ordering::SeqCst)
    }
}

struct ForwardedGraph {
    directory: tempfile::TempDir,
    identity: ConsensusIdentity,
    forward_placement: ForwardPlacement,
    replicas: [PrimaryReplica; 3],
    routers: [PrimaryRouter; 3],
    clocks: [Clock; 3],
    owners: Vec<JoinHandle<PrimaryOwner>>,
    forward_stops: Vec<Arc<Notify>>,
    forward_tasks: Vec<JoinHandle<()>>,
    #[cfg(feature = "consensus-driver-testkit")]
    lose_next_reply: [Arc<dyn Fn() + Send + Sync>; 3],
    #[cfg(feature = "consensus-driver-testkit")]
    controls: [cluster::consensus::driver::testing::NetworkControl; 3],
}

impl ForwardedGraph {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let raft_sockets: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let fwd_sockets: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let identity = ConsensusIdentity::new(
            "tx-group-537".into(),
            "group-one".into(),
            namespace(),
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: raft_sockets[i].local_addr().unwrap(),
            }),
        )
        .unwrap();
        let fwd_addrs: [SocketAddr; 3] =
            std::array::from_fn(|i| fwd_sockets[i].local_addr().unwrap());
        drop(raft_sockets);
        drop(fwd_sockets);
        let forward_placement = ForwardPlacement::new(identity.clone(), fwd_addrs).unwrap();

        let clocks = [Clock::new(1_000), Clock::new(2_000), Clock::new(9_000)];
        let options = DriverOptions {
            tick_interval: None,
            election_ticks: 10,
            ..Default::default()
        };
        let mut limits = ApplicationLimits {
            max_originals: 4,
            ..Default::default()
        };
        limits.original_bytes = 4 * limits.original_charge().unwrap();

        let mut replicas = Vec::with_capacity(3);
        let mut routers = Vec::with_capacity(3);
        let mut owners = Vec::with_capacity(3);
        let mut forward_stops = Vec::with_capacity(3);
        let mut forward_tasks = Vec::with_capacity(3);
        #[cfg(feature = "consensus-driver-testkit")]
        let mut lose_next_reply: Vec<Arc<dyn Fn() + Send + Sync>> = Vec::with_capacity(3);
        #[cfg(feature = "consensus-driver-testkit")]
        let mut controls = Vec::with_capacity(3);

        for (i, clock) in clocks.iter().enumerate() {
            let (mut owner, replica) = PrimaryOwner::bind(
                identity.clone(),
                i as u64 + 1,
                options.clone(),
                limits,
                clock.primary(),
                true,
                || ConsensusFjallStore::open(directory.path().join(format!("store-{i}"))),
            )
            .await
            .unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            controls.push(owner.network_control());
            let (mut forward_owner, router) =
                ForwardOwner::bind(forward_placement.clone(), replica.clone())
                    .await
                    .unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            {
                let arm = forward_owner.mutation_reply_loss();
                lose_next_reply.push(Arc::new(arm));
            }
            let stop = Arc::new(Notify::new());
            let stop_task = Arc::clone(&stop);
            let fwd_task = tokio::spawn(async move {
                tokio::select! {
                    _ = stop_task.notified() => {}
                    result = forward_owner.serve() => {
                        let _ = result;
                    }
                }
                let report = forward_owner.finish().await;
                assert_eq!(report.panicked, 0, "forwarding task panicked");
            });
            let owner_task = tokio::spawn(async move {
                owner.run().await;
                owner
            });
            replicas.push(replica);
            routers.push(router);
            owners.push(owner_task);
            forward_stops.push(stop);
            forward_tasks.push(fwd_task);
        }

        Self {
            directory,
            identity,
            forward_placement,
            replicas: replicas.try_into().ok().unwrap(),
            routers: routers.try_into().ok().unwrap(),
            clocks,
            owners,
            forward_stops,
            forward_tasks,
            #[cfg(feature = "consensus-driver-testkit")]
            lose_next_reply: lose_next_reply.try_into().ok().unwrap(),
            #[cfg(feature = "consensus-driver-testkit")]
            controls: controls.try_into().ok().unwrap(),
        }
    }

    async fn elect(&self, slot: usize) {
        timeout(WAIT, async {
            loop {
                let status = self.replicas[slot].driver_status();
                if status.role == Role::Leader
                    && status.applied != 0
                    && status.applied == status.observed_last
                {
                    break;
                }
                if status.role != Role::Leader {
                    // Advance check_quorum election_elapsed on a non-leader peer so
                    // check_quorum does not reject the new candidate's RequestVote.
                    for (i, replica) in self.replicas.iter().enumerate() {
                        if i != slot && replica.driver_status().role != Role::Leader {
                            for _ in 0..10 {
                                replica.tick().unwrap().wait().await.unwrap();
                            }
                        }
                    }
                    self.replicas[slot]
                        .campaign()
                        .unwrap()
                        .wait()
                        .await
                        .unwrap();
                }
                for _ in 0..20 {
                    let s = self.replicas[slot].driver_status();
                    if s.role == Role::Leader && s.applied != 0 && s.applied == s.observed_last {
                        return;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            }
        })
        .await
        .expect("timed out: elected leader applied current-term blank");
    }

    async fn wait_all_applied(&self, min_applied: u64) {
        timeout(WAIT, async {
            while !self
                .replicas
                .iter()
                .all(|replica| replica.driver_status().applied >= min_applied)
            {
                // With `tick_interval: None`, tick the current leader so it
                // sends a heartbeat carrying the latest commit index to any
                // lagging follower.
                for replica in &self.replicas {
                    if replica.driver_status().role == Role::Leader {
                        let _ = replica.tick().unwrap().wait().await;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out: all three replicas caught up");
    }

    async fn finish_into_owners(&mut self) -> Vec<PrimaryOwner> {
        for stop in self.forward_stops.drain(..) {
            stop.notify_one();
        }
        for task in self.forward_tasks.drain(..) {
            timeout(WAIT, task).await.unwrap().unwrap();
        }
        for replica in &self.replicas {
            replica.retire();
        }
        let mut finished = Vec::with_capacity(self.owners.len());
        for running in self.owners.drain(..) {
            let owner = timeout(WAIT, running).await.unwrap().unwrap();
            assert!(owner.error().is_none(), "owner failed: {:?}", owner.error());
            finished.push(owner);
        }
        finished
    }

    async fn reopen_in_place(&mut self) {
        let owners = self.finish_into_owners().await;
        let mut replicas = Vec::with_capacity(3);
        let mut routers = Vec::with_capacity(3);
        let mut running_owners = Vec::with_capacity(3);
        let mut forward_stops = Vec::with_capacity(3);
        let mut forward_tasks = Vec::with_capacity(3);
        #[cfg(feature = "consensus-driver-testkit")]
        let mut lose_next_reply: Vec<Arc<dyn Fn() + Send + Sync>> = Vec::with_capacity(3);
        #[cfg(feature = "consensus-driver-testkit")]
        let mut controls = Vec::with_capacity(3);

        for owner in owners {
            let closed = owner.into_closed().ok().expect("finished owner closes");
            let (mut owner, replica) = closed.reopen().await.unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            controls.push(owner.network_control());
            let (mut forward_owner, router) =
                ForwardOwner::bind(self.forward_placement.clone(), replica.clone())
                    .await
                    .unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            {
                let arm = forward_owner.mutation_reply_loss();
                lose_next_reply.push(Arc::new(arm));
            }
            let stop = Arc::new(Notify::new());
            let stop_task = Arc::clone(&stop);
            let fwd_task = tokio::spawn(async move {
                tokio::select! {
                    _ = stop_task.notified() => {}
                    result = forward_owner.serve() => {
                        let _ = result;
                    }
                }
                let report = forward_owner.finish().await;
                assert_eq!(report.panicked, 0, "reopened forwarding task panicked");
            });
            let owner_task = tokio::spawn(async move {
                owner.run().await;
                owner
            });
            replicas.push(replica);
            routers.push(router);
            running_owners.push(owner_task);
            forward_stops.push(stop);
            forward_tasks.push(fwd_task);
        }

        self.replicas = replicas.try_into().ok().unwrap();
        self.routers = routers.try_into().ok().unwrap();
        self.owners = running_owners;
        self.forward_stops = forward_stops;
        self.forward_tasks = forward_tasks;
        #[cfg(feature = "consensus-driver-testkit")]
        {
            self.lose_next_reply = lose_next_reply.try_into().ok().unwrap();
            self.controls = controls.try_into().ok().unwrap();
        }
    }

    async fn finish(&mut self) {
        let _ = self.finish_into_owners().await;
    }
}

fn stale_gen2_queue_binding() -> EntityBinding {
    #[derive(serde::Serialize)]
    struct ExistingOwnerHead {
        generation: u64,
        kind: u8,
        retired: bool,
    }
    let local = StateMachine::new(MemoryStore::default());
    local
        .apply(&Command::new(
            namespace(),
            queue(),
            Timestamp::UNIX_EPOCH,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ))
        .unwrap();
    local
        .store()
        .apply(
            WriteBatch::default().put(
                domain::keys::entity_metadata(&namespace(), &queue()),
                domain::codec::encode(&ExistingOwnerHead {
                    generation: 2,
                    kind: 0,
                    retired: false,
                })
                .unwrap(),
            ),
        )
        .unwrap();
    local.bind_entity(&namespace(), &queue()).unwrap()
}

#[test]
fn consensus_store_accepts_same_placement_v17_and_refuses_foreign_or_forbidden_versions() {
    let ns = namespace();
    let identity = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-one".into(),
        ns.clone(),
        [
            Voter {
                id: 1,
                endpoint: "127.0.0.1:21001".parse().unwrap(),
            },
            Voter {
                id: 2,
                endpoint: "127.0.0.1:21002".parse().unwrap(),
            },
            Voter {
                id: 3,
                endpoint: "127.0.0.1:21003".parse().unwrap(),
            },
        ],
    )
    .unwrap();
    let placement = FixedPlacement::from_identity(identity.clone())
        .transaction_placement()
        .clone();

    let local = StateMachine::new(MemoryStore::default());
    local
        .apply(&Command::new(
            ns.clone(),
            queue(),
            Timestamp::from_millis(1),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ))
        .unwrap();
    let binding = local.bind_entity(&ns, &queue()).unwrap();
    let authority = placement.bind_authority(binding.clone()).unwrap();
    let tx = PlacementGroupTransaction::new(
        placement.clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority,
            bytes: amqp_message("store-v17", b"ok"),
        }],
    )
    .unwrap();
    let v17_bytes = TransactionProposal::new(tx, Timestamp::from_millis(50))
        .unwrap()
        .encode()
        .unwrap();

    // DurableProposal::decode fences V17 while ReplicatedProposal::decode accepts it.
    assert_eq!(
        DurableProposal::decode(&v17_bytes),
        Err(DurableProposalError::UnsupportedVersion(17))
    );
    assert!(matches!(
        ReplicatedProposal::decode(&v17_bytes).unwrap(),
        ReplicatedProposal::Transaction(_)
    ));

    let mut store = ConsensusStore::bootstrap(
        ConsensusMemoryStore::default(),
        identity.clone(),
        1,
        RetainedLogLimits::default(),
    )
    .unwrap();

    let hs = cluster::consensus::raft::eraftpb::HardState {
        term: 1,
        ..Default::default()
    };
    let mut valid_entry = Entry::default();
    valid_entry.set_entry_type(EntryType::EntryNormal);
    valid_entry.term = 1;
    valid_entry.index = 1;
    valid_entry.data = v17_bytes.clone().into();
    store.persist(&[valid_entry], Some(&hs)).unwrap();
    assert_eq!(store.last_index().unwrap(), 1);

    // Foreign placement fingerprint V17 is refused without advancing last_index.
    let foreign_placement = TransactionPlacement::new(ns.clone(), [0xEE; 32]);
    let foreign_auth = foreign_placement.bind_authority(binding).unwrap();
    let foreign_tx = PlacementGroupTransaction::new(
        foreign_placement,
        vec![PlacementTransactionOperation::SendAmqp {
            authority: foreign_auth,
            bytes: amqp_message("foreign", b"no"),
        }],
    )
    .unwrap();
    let mut foreign_entry = Entry::default();
    foreign_entry.set_entry_type(EntryType::EntryNormal);
    foreign_entry.term = 1;
    foreign_entry.index = 2;
    foreign_entry.data = TransactionProposal::new(foreign_tx, Timestamp::from_millis(51))
        .unwrap()
        .encode()
        .unwrap()
        .into();
    assert!(matches!(
        store.persist(&[foreign_entry], None),
        Err(ConsensusError::ForeignIdentity)
    ));
    assert_eq!(store.last_index().unwrap(), 1);

    // V11, V12, and V16 (reserved for #534) are strictly refused.
    for forbidden_version in [11u32, 12, 16] {
        let mut bad = v17_bytes.clone();
        bad[4..8].copy_from_slice(&forbidden_version.to_be_bytes());
        let mut entry = Entry::default();
        entry.set_entry_type(EntryType::EntryNormal);
        entry.term = 1;
        entry.index = 2;
        entry.data = bad.into();
        assert!(matches!(
            store.persist(&[entry], None),
            Err(ConsensusError::Proposal(_))
        ));
        assert_eq!(store.last_index().unwrap(), 1);
    }

    // Ordinary V1..V15 command still persists right after V17.
    let mut ordinary = Entry::default();
    ordinary.set_entry_type(EntryType::EntryNormal);
    ordinary.term = 1;
    ordinary.index = 2;
    ordinary.data = DurableProposal::unbound(Command::new(
        ns,
        queue(),
        Timestamp::from_millis(60),
        CommandKind::ExpireLocks,
    ))
    .encode()
    .unwrap()
    .into();
    store.persist(&[ordinary], None).unwrap();
    assert_eq!(store.last_index().unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_forwarded_v17_transaction_commits_atomically_across_three_fjall_replicas_and_reopens()
 {
    let mut graph = ForwardedGraph::new().await;
    let ns = namespace();
    let sub_path = topic().subscription(&sub_name()).unwrap();

    // Un-elected cluster refuses with definite non-admission and zero admitted originals.
    let fixed_unready = FixedPlacement::from_router(&graph.routers[2]);
    let pre_last = graph.replicas[0].driver_status().observed_last;

    graph.elect(0).await;
    let follower_router = graph.routers[2].clone();
    let fixed = FixedPlacement::from_router(&follower_router);
    assert_eq!(fixed.fingerprint(), fixed_unready.fingerprint());

    // Setup queues, topic, subscription, and locked deliveries via follower forwarding.
    for (entity, kind) in [
        (
            queue(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ),
        (
            other_queue(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ),
        (
            topic(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        ),
        (
            topic(),
            CommandKind::CreateSubscription {
                name: sub_name(),
                config: SubscriptionConfig::default(),
            },
        ),
        (queue(), send_cmd("seed-q")),
        (topic(), send_cmd("seed-t")),
    ] {
        let result = follower_router
            .propose(&ns, entity, kind, deadline())
            .await
            .unwrap();
        assert!(matches!(result.outcome, IndexedApplyOutcome::Applied(_)));
    }

    let q_auth = fixed
        .capture_authority(
            &follower_router,
            &ns,
            &queue(),
            TransactionTargetRole::QueueSettle,
            deadline(),
        )
        .await
        .unwrap()
        .into_authority();
    let other_auth = fixed
        .capture_authority(
            &follower_router,
            &ns,
            &other_queue(),
            TransactionTargetRole::QueueSend,
            deadline(),
        )
        .await
        .unwrap()
        .into_authority();
    let topic_auth = fixed
        .capture_authority(
            &follower_router,
            &ns,
            &topic(),
            TransactionTargetRole::TopicPublish,
            deadline(),
        )
        .await
        .unwrap()
        .into_authority();
    let inherited_sub = fixed
        .capture_inherited_subscription(&follower_router, &ns, &topic(), &sub_name(), deadline())
        .await
        .unwrap();
    let sub_auth = inherited_sub.subscription().authority().clone();

    // Validate target read query succeeds for valid roles and refuses invalid role/kind.
    fixed
        .validate_transaction_target(
            &follower_router,
            &other_auth,
            TransactionTargetRole::QueueSend,
            deadline(),
        )
        .await
        .unwrap();
    fixed
        .validate_transaction_target(
            &follower_router,
            &topic_auth,
            TransactionTargetRole::TopicPublish,
            deadline(),
        )
        .await
        .unwrap();
    fixed
        .validate_transaction_target(
            &follower_router,
            &sub_auth,
            TransactionTargetRole::SubscriptionSettle,
            deadline(),
        )
        .await
        .unwrap();
    assert!(
        fixed
            .validate_transaction_target(
                &follower_router,
                &topic_auth,
                TransactionTargetRole::QueueSend,
                deadline(),
            )
            .await
            .is_err()
    );

    // Lock one message on `orders` and one on `events/subscriptions/audit`.
    let q_delivery = match fixed
        .propose_with_authority(
            &follower_router,
            &q_auth,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                session: None,
                lock_duration_millis: Some(60_000),
            },
            deadline(),
        )
        .await
        .unwrap()
        .outcome
    {
        IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) => delivery,
        other => panic!("expected locked queue delivery, got {other:?}"),
    };
    let sub_delivery = match fixed
        .propose_with_authority(
            &follower_router,
            &sub_auth,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                session: None,
                lock_duration_millis: Some(60_000),
            },
            deadline(),
        )
        .await
        .unwrap()
        .outcome
    {
        IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) => delivery,
        other => panic!("expected locked subscription delivery, got {other:?}"),
    };

    // Expired deadline before admission refuses cleanly with zero new originals.
    let expired_tx = PlacementGroupTransaction::new(
        fixed.transaction_placement().clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: other_auth.clone(),
            bytes: amqp_message("expired", b"never"),
        }],
    )
    .unwrap();
    let last_before_expired = graph.replicas[0].driver_status().observed_last;
    let expired_err = fixed
        .propose_transaction(
            &follower_router,
            expired_tx,
            Instant::now() - Duration::from_millis(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        expired_err,
        PlacementResolutionError::Primary(PrimaryError::Unavailable)
    ));
    assert!(expired_err.is_definite_non_admission());
    assert_eq!(
        graph.replicas[0].driver_status().observed_last,
        last_before_expired
    );

    // Submit one atomic V17 transaction from follower 2 to primary 0.
    let q_bytes = amqp_message("tx-q-1", b"queue-payload");
    let t_bytes = amqp_message("tx-t-1", b"topic-payload");
    let tx = PlacementGroupTransaction::new(
        fixed.transaction_placement().clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: other_auth.clone(),
                bytes: q_bytes.clone(),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: topic_auth.clone(),
                bytes: t_bytes.clone(),
            },
            PlacementTransactionOperation::Complete {
                authority: q_auth,
                sequence: q_delivery.sequence,
                lock_token: q_delivery.lock.unwrap().token,
            },
            PlacementTransactionOperation::Complete {
                authority: sub_auth,
                sequence: sub_delivery.sequence,
                lock_token: sub_delivery.lock.unwrap().token,
            },
        ],
    )
    .unwrap();

    graph.clocks[0].set(5_000);
    let primary_samples_before = graph.clocks[0].samples();
    let follower_samples_before = graph.clocks[2].samples();
    let applied = fixed
        .propose_transaction(&follower_router, tx.clone(), deadline())
        .await
        .unwrap();
    assert_eq!(graph.clocks[0].samples(), primary_samples_before + 1);
    assert_eq!(graph.clocks[2].samples(), follower_samples_before);
    let IndexedApplyOutcome::Applied(CommandOutcome::TransactionCommitted {
        outcomes,
        deliverable_entities,
    }) = applied.outcome
    else {
        panic!("expected TransactionCommitted, got {:?}", applied.outcome);
    };
    assert_eq!(
        outcomes,
        vec![
            TransactionOperationOutcome::Sent {
                sequence: SequenceNumber::new(1),
            },
            TransactionOperationOutcome::Published {
                sequence: SequenceNumber::new(2),
            },
            TransactionOperationOutcome::Completed,
            TransactionOperationOutcome::Completed,
        ]
    );
    assert!(deliverable_entities.contains(&other_queue()));
    assert!(deliverable_entities.contains(&sub_path));
    let expected_v17_bytes = TransactionProposal::new(tx, Timestamp::from_millis(5_000))
        .unwrap()
        .encode()
        .unwrap();

    // Stale generation-2 binding with equal-looking sequence/lock refuses deterministically.
    let stale_auth = fixed
        .transaction_placement()
        .bind_authority(stale_gen2_queue_binding())
        .unwrap();
    let stale_tx = PlacementGroupTransaction::new(
        fixed.transaction_placement().clone(),
        vec![PlacementTransactionOperation::Complete {
            authority: stale_auth,
            sequence: SequenceNumber::new(1),
            lock_token: LockToken::new(1),
        }],
    )
    .unwrap();
    let stale_res = fixed
        .propose_transaction(&follower_router, stale_tx, deadline())
        .await
        .unwrap();
    assert_eq!(
        stale_res.outcome,
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding)
    );

    // Leader change to replica 1: follower 2 forwards a second V17 transaction to the new primary.
    graph.wait_all_applied(stale_res.raft_index).await;
    graph.elect(1).await;
    graph.clocks[1].set(6_000);
    let post_election_tx = PlacementGroupTransaction::new(
        fixed.transaction_placement().clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: other_auth,
            bytes: amqp_message("post-election", b"ok"),
        }],
    )
    .unwrap();
    let post_res = fixed
        .propose_transaction(&graph.routers[2], post_election_tx, deadline())
        .await
        .unwrap();
    assert!(matches!(
        post_res.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::TransactionCommitted { .. })
    ));
    graph.wait_all_applied(post_res.raft_index).await;

    // Reopen all three Fjall stores in place (validating F2/F0/F1 + CommittedReplay).
    graph.reopen_in_place().await;
    graph.finish().await;

    // Inspect all 3 Fjall stores directly: identical V17 bytes in F0 Journal and F2 ConsensusStore,
    // plus identical domain state and CommittedReplay verification.
    assert_eq!(pre_last, 0);
    for slot in 0..3 {
        let store = ConsensusFjallStore::open(graph.directory.path().join(format!("store-{slot}")))
            .unwrap();

        // Partition raw rows into F2 mirror (ConsensusStore) and F0/F1/domain mirror.
        let mut f2_mirror = ConsensusMemoryStore::default();
        let mirror = MemoryStore::default();
        let mut cursor = Vec::new();
        loop {
            let page = store.scan_from(b"", &cursor, 64).unwrap();
            if page.is_empty() {
                break;
            }
            let last_key = page.last().unwrap().0.clone();
            let mut f2_batch = WriteBatch::default();
            let mut domain_batch = WriteBatch::default();
            for (k, v) in page {
                if k.starts_with(&[0xF2]) {
                    f2_batch.push_put(k, v);
                } else {
                    domain_batch.push_put(k, v);
                }
            }
            if !f2_batch.is_empty() {
                f2_mirror.apply(f2_batch).unwrap();
            }
            if !domain_batch.is_empty() {
                mirror.apply(domain_batch).unwrap();
            }
            cursor = last_key;
            cursor.push(0);
        }

        // Check F2 ConsensusStore contains the exact V17 bytes at `applied.raft_index`.
        let cstore = ConsensusStore::open(
            f2_mirror,
            graph.identity.clone(),
            slot as u64 + 1,
            RetainedLogLimits::default(),
        )
        .unwrap();
        let f2_entries = cstore.read_entries(applied.raft_index, 1).unwrap();
        assert_eq!(f2_entries.len(), 1);
        assert_eq!(f2_entries[0].data.as_ref(), expected_v17_bytes.as_slice());

        let journal_entries = Journal::open(mirror.clone())
            .unwrap()
            .read_committed(1, 64)
            .unwrap();
        assert!(
            journal_entries
                .iter()
                .any(|entry| entry.payload() == expected_v17_bytes.as_slice()),
            "replica {slot} F0 journal missing exact V17 original bytes"
        );
        let replay = CommittedReplay::open(mirror.clone()).unwrap();
        assert!(replay.committed_index().unwrap() >= 3);

        let machine = StateMachine::new(mirror);
        // Completed deliveries removed.
        assert!(
            machine
                .message(&ns, &queue(), q_delivery.sequence)
                .unwrap()
                .is_none()
        );
        assert!(
            machine
                .message(&ns, &sub_path, sub_delivery.sequence)
                .unwrap()
                .is_none()
        );
        // Queue and subscription received exact AMQP bytes.
        let stored_q = machine
            .message(&ns, &other_queue(), SequenceNumber::new(1))
            .unwrap()
            .unwrap();
        assert_eq!(stored_q.envelope.unwrap().as_bytes(), q_bytes.as_slice());
        assert!(
            machine
                .message(&ns, &other_queue(), SequenceNumber::new(2))
                .unwrap()
                .is_some()
        );
        let sub_ready = machine.ready_sequences(&ns, &sub_path, 8).unwrap();
        assert_eq!(sub_ready.len(), 1);
        let stored_sub = machine
            .message(&ns, &sub_path, sub_ready[0])
            .unwrap()
            .unwrap();
        assert_eq!(stored_sub.envelope.unwrap().as_bytes(), t_bytes.as_slice());
    }
}

#[cfg(feature = "consensus-driver-testkit")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn minority_unavailable_and_lost_mutation_reply_never_resubmit_or_rollback() {
    let mut graph = ForwardedGraph::new().await;
    let ns = namespace();
    graph.elect(0).await;

    let follower_router = graph.routers[2].clone();
    let fixed = FixedPlacement::from_router(&follower_router);
    follower_router
        .propose(
            &ns,
            queue(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            deadline(),
        )
        .await
        .unwrap();
    let q_auth = fixed
        .capture_authority(
            &follower_router,
            &ns,
            &queue(),
            TransactionTargetRole::QueueSend,
            deadline(),
        )
        .await
        .unwrap()
        .into_authority();

    // 1. Minority / partitioned quorum: block leader 1 from peers 2 and 3 so majority cannot commit.
    graph.controls[0].block([2, 3, 0]);
    graph.controls[1].block([1, 0, 0]);
    graph.controls[2].block([1, 0, 0]);
    let minor_tx = PlacementGroupTransaction::new(
        fixed.transaction_placement().clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: q_auth.clone(),
            bytes: amqp_message("minority", b"blocked"),
        }],
    )
    .unwrap();
    let err = fixed
        .propose_transaction(
            &follower_router,
            minor_tx,
            Instant::now() + Duration::from_millis(300),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PlacementResolutionError::Primary(PrimaryError::Unavailable | PrimaryError::Unknown)
    ));
    // Unblock quorum and elect clean leader if needed.
    for control in &graph.controls {
        control.block([0, 0, 0]);
    }
    graph.elect(0).await;

    // 2. Reply loss after live primary admission -> returns Unknown (never rollback, never resubmit).
    let before_last = graph.replicas[0].driver_status().observed_last;
    (graph.lose_next_reply[0])();
    let lost_tx = PlacementGroupTransaction::new(
        fixed.transaction_placement().clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: q_auth,
            bytes: amqp_message("lost-reply-single-apply", b"once"),
        }],
    )
    .unwrap();
    let err = fixed
        .propose_transaction(&follower_router, lost_tx, deadline())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PlacementResolutionError::Primary(PrimaryError::Unknown)
    ));
    assert!(!err.is_definite_non_admission());

    // Wait for all replicas to apply the single committed original, then reopen and verify exact single apply.
    graph.wait_all_applied(before_last + 1).await;
    graph.reopen_in_place().await;
    graph.finish().await;

    let store = ConsensusFjallStore::open(graph.directory.path().join("store-0")).unwrap();
    let mirror = MemoryStore::default();
    let mut cursor = Vec::new();
    loop {
        let page = store.scan_from(b"", &cursor, 64).unwrap();
        if page.is_empty() {
            break;
        }
        let last_key = page.last().unwrap().0.clone();
        let mut batch = WriteBatch::default();
        for (k, v) in page {
            if !k.starts_with(&[0xF2]) {
                batch.push_put(k, v);
            }
        }
        if !batch.is_empty() {
            mirror.apply(batch).unwrap();
        }
        cursor = last_key;
        cursor.push(0);
    }
    let machine = StateMachine::new(mirror);
    let ready = machine.ready_sequences(&ns, &queue(), 8).unwrap();
    let mut count = 0usize;
    for seq in ready {
        if let Some(msg) = machine.message(&ns, &queue(), seq).unwrap()
            && msg.message_id == "lost-reply-single-apply"
        {
            count += 1;
        }
    }
    assert_eq!(
        count, 1,
        "lost-reply V17 transaction must apply exactly once"
    );
}
