//! End-to-end verification of issue #587:
//! - caller-originated deadline and pre-admission cancellation across ingress,
//!   broker queue, native gRPC timeout, and loopback forwarding without restart;
//! - primary-only clock stamping, refused-original floor retention across
//!   failover, regression clamping/refusal, and zero-stamp consistent reads;
//! - consistent reads, cursor validation, per-page leader changes, lock-free
//!   ready probes, unsupported-surface refusal, and minority refusal;
//! - adverse error classification boundaries and orderly replicated shutdown.

#![cfg_attr(test, recursion_limit = "256")]

mod admin_tls;
#[path = "routing_owner_fence/ordinary_tls.rs"]
mod ordinary_tls;
#[cfg(feature = "local-partition-test-support")]
#[path = "routing_owner_fence/readiness.rs"]
mod readiness;
#[path = "../src/test_deadline.rs"]
mod test_deadline;

use std::{
    error::Error,
    net::TcpListener as StdTcpListener,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use admin_api::{
    CreateEntityRequest, EntityAddress, EntityGeneration, EntityKind, EntityLifecycleRequest,
    EntityOptions, EntityUpdateOptions, GetEntityRequest, LIFECYCLE_EPOCH_BYTES,
    ListEntitiesRequest, ServiceError, UnsupportedFeature,
    atom::{
        https::Refusal,
        queue::{QueueBackend, QueueWrite},
        queue_delete::QueueDeleteBackend,
        rules::{RuleMutation, RuleQuery, RuleReadBackend, RuleWriteBackend},
        subscription::{SubscriptionBackend, SubscriptionWrite},
        subscription_delete::SubscriptionDeleteBackend,
        topic::{TopicBackend, TopicWrite},
        topic_delete::TopicDeleteBackend,
    },
    rpc::BackendErrorKind,
    wire,
};
use admin_tls::{ROOT, claims, client, list, policy, request, sign};
use auth::{JwtPolicy, ResourceScope};
use cluster::consensus::{
    ConsensusIdentity, Voter,
    driver::{
        DriverOptions, Role,
        application::ApplicationLimits,
        primary::{
            ForwardOwner, ForwardPlacement, ForwardReport, MAX_READY_SEQUENCES,
            MAX_TIMER_ENTITY_PAGE, PrimaryClock, PrimaryError, PrimaryOwner, PrimaryReplica,
            PrimaryRouter,
        },
    },
};
use domain::{
    AdminCatalogError, AdminCatalogKind, BrokerError, CommandKind, CommandOutcome,
    EntityBindingKind, EntityPath, NamespaceName, QueueConfig, QueueTransaction, ReceiveMode,
    RuleName, SequenceNumber, SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig,
    TransactionOperation,
};
use protocol_amqp::{AmqpListener, AmqpListenerExit, Broker as ProtocolBroker, BrokerRejection};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use server::{
    AdminListenerService, AdminService, AdminTlsConfig, Broker, ProposeError, RequestControl,
    RetirementError, ShutdownBudget, ShutdownTrigger, SubmitError, TimerThread,
    classify_admin_error, serve_transports, shut_down_with_admin, with_request_control,
};
use storage::ConsensusFjallStore;
use tempfile::TempDir;
use test_deadline::WAIT;
use tokio::{
    net::TcpListener,
    runtime::Handle,
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct CountingClock {
    now: Arc<AtomicU64>,
    samples: Arc<AtomicU64>,
    stamps: Arc<AtomicU64>,
}

impl CountingClock {
    fn new(now: u64) -> Self {
        Self {
            now: Arc::new(AtomicU64::new(now)),
            samples: Arc::default(),
            stamps: Arc::default(),
        }
    }

    fn set(&self, now: u64) {
        self.now.store(now, Ordering::SeqCst);
    }

    fn samples(&self) -> u64 {
        self.samples.load(Ordering::SeqCst)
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
        .with_stamp_counter(self.stamps.clone())
    }
}

struct RunningForward {
    stop: oneshot::Sender<()>,
    task: JoinHandle<ForwardReport>,
}

impl RunningForward {
    fn spawn(mut owner: ForwardOwner) -> Self {
        let (stop, requested) = oneshot::channel();
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = requested => {}
                result = owner.serve() => {
                    result.expect("forwarding listener served cleanly");
                }
            }
            owner.finish().await
        });
        Self { stop, task }
    }

    async fn finish(self) {
        let _ = self.stop.send(());
        let report = timeout(WAIT, self.task)
            .await
            .expect("forwarding owner joined in time")
            .expect("forwarding owner did not panic");
        assert_eq!(report.panicked, 0, "forwarding exchange panicked");
    }
}

struct ReplicatedCluster {
    #[cfg(feature = "local-partition-test-support")]
    controls: Vec<cluster::consensus::driver::testing::NetworkControl>,
    _directory: Arc<TempDir>,
    placement: ConsensusIdentity,
    clocks: [CountingClock; 3],
    replicas: [PrimaryReplica; 3],
    owners: [Option<JoinHandle<()>>; 3],
    forwards: [Option<RunningForward>; 3],
    forward_routers: [PrimaryRouter; 3],
}

impl ReplicatedCluster {
    async fn start(initial_time: u64, election_ticks: usize) -> Self {
        Self::with_limits(initial_time, election_ticks, 4).await
    }

    async fn with_limits(initial_time: u64, election_ticks: usize, max_originals: usize) -> Self {
        let directory = TempDir::new().unwrap();
        let namespace = NamespaceName::new("tenant").unwrap();
        let raft_sockets: [_; 3] =
            std::array::from_fn(|_| StdTcpListener::bind("127.0.0.1:0").unwrap());
        let forward_sockets: [_; 3] =
            std::array::from_fn(|_| StdTcpListener::bind("127.0.0.1:0").unwrap());
        let placement = ConsensusIdentity::new(
            "routing-fence-fixture".into(),
            "fixed-group".into(),
            namespace,
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: raft_sockets[i].local_addr().unwrap(),
            }),
        )
        .unwrap();
        let forward_addrs = std::array::from_fn(|i| forward_sockets[i].local_addr().unwrap());
        drop(raft_sockets);
        drop(forward_sockets);

        let forward_placement = ForwardPlacement::new(placement.clone(), forward_addrs).unwrap();
        let clocks = std::array::from_fn(|_| CountingClock::new(initial_time));
        let options = DriverOptions {
            tick_interval: Some(Duration::from_millis(30)),
            heartbeat_ticks: 1,
            election_ticks,
            ..DriverOptions::default()
        };
        let mut limits = ApplicationLimits {
            max_originals,
            ..ApplicationLimits::default()
        };
        limits.original_bytes = limits.original_charge().unwrap() * limits.max_originals;

        let mut bound = Vec::with_capacity(3);
        for (slot, voter) in placement.voters().iter().enumerate() {
            let store = directory.path().join(format!("store-{}", voter.id));
            let (owner, replica) = PrimaryOwner::bind(
                placement.clone(),
                voter.id,
                options.clone(),
                limits,
                clocks[slot].primary(),
                true,
                || ConsensusFjallStore::open(store),
            )
            .await
            .unwrap();
            #[cfg(feature = "local-partition-test-support")]
            let (forward_owner, router) = {
                let links = owner.network_control();
                forward_placement
                    .clone()
                    .bind(voter.id)
                    .await
                    .unwrap()
                    .attach_partition(replica.clone(), links)
                    .unwrap()
            };
            #[cfg(not(feature = "local-partition-test-support"))]
            let (forward_owner, router) =
                ForwardOwner::bind(forward_placement.clone(), replica.clone())
                    .await
                    .unwrap();
            bound.push((owner, replica, forward_owner, router));
        }
        Self::run(Arc::new(directory), placement, clocks, bound)
    }

    fn run(
        directory: Arc<TempDir>,
        placement: ConsensusIdentity,
        clocks: [CountingClock; 3],
        bound: Vec<(PrimaryOwner, PrimaryReplica, ForwardOwner, PrimaryRouter)>,
    ) -> Self {
        #[cfg(feature = "local-partition-test-support")]
        let mut controls = Vec::with_capacity(3);
        let mut replicas = Vec::with_capacity(3);
        let mut owners = Vec::with_capacity(3);
        let mut forwards = Vec::with_capacity(3);
        let mut forward_routers = Vec::with_capacity(3);
        for (mut owner, replica, forward_owner, router) in bound {
            #[cfg(feature = "local-partition-test-support")]
            controls.push(owner.network_control());
            let owner_task = tokio::spawn(async move {
                let report = owner.run().await;
                assert!(owner.error().is_none(), "owner failed: {:?}", owner.error());
                assert_eq!(report.panics, 0, "replica peer transport panicked");
            });
            replicas.push(replica);
            owners.push(Some(owner_task));
            forwards.push(Some(RunningForward::spawn(forward_owner)));
            forward_routers.push(router);
        }

        Self {
            #[cfg(feature = "local-partition-test-support")]
            controls,
            _directory: directory,
            placement,
            clocks,
            replicas: replicas.try_into().ok().unwrap(),
            owners: owners.try_into().ok().unwrap(),
            forwards: forwards.try_into().ok().unwrap(),
            forward_routers: forward_routers.try_into().ok().unwrap(),
        }
    }

    fn local_router(&self, ingress_voter: u64) -> PrimaryRouter {
        PrimaryRouter::new(self.placement.clone(), self.replicas.clone(), ingress_voter).unwrap()
    }

    fn forward_router(&self, slot: usize) -> PrimaryRouter {
        self.forward_routers[slot].clone()
    }

    fn total_samples(&self) -> u64 {
        self.clocks.iter().map(CountingClock::samples).sum()
    }

    async fn wait_for_leader(&self, slot: usize) {
        self.replicas[slot]
            .campaign()
            .unwrap()
            .wait()
            .await
            .unwrap();
        wait_for("initial leader applied current-term entry", || {
            let status = self.replicas[slot].driver_status();
            status.role == Role::Leader
                && status.applied > 0
                && status.applied == status.observed_last
        })
        .await;
    }

    async fn sync_followers_to(&self, leader_slot: usize) {
        let target = self.replicas[leader_slot].status().applied_ordinal;
        wait_for("followers caught up to leader ordinal", || {
            self.replicas.iter().enumerate().all(|(slot, replica)| {
                self.owners[slot].is_none() || replica.status().applied_ordinal >= target
            })
        })
        .await;
    }

    async fn retire_node(&mut self, slot: usize) {
        if let Some(forward) = self.forwards[slot].take() {
            forward.finish().await;
        }
        self.replicas[slot].retire();
        if let Some(owner) = self.owners[slot].take() {
            timeout(WAIT, owner)
                .await
                .expect("retired replica owner joined in time")
                .expect("retired replica owner did not panic");
        }
    }

    /// Retires `leader_slot` after syncing survivors and returns whichever
    /// surviving replica wins the subsequent election in a higher term.
    async fn failover_from(&mut self, leader_slot: usize) -> usize {
        self.sync_followers_to(leader_slot).await;
        let previous_term = self.replicas[leader_slot].driver_status().term;
        self.retire_node(leader_slot).await;
        let mut elected = None;
        timeout(WAIT, async {
            loop {
                for slot in 0..3 {
                    if self.owners[slot].is_none() {
                        continue;
                    }
                    let status = self.replicas[slot].driver_status();
                    if status.role == Role::Leader
                        && status.term > previous_term
                        && status.applied > 0
                        && status.applied == status.observed_last
                    {
                        elected = Some(slot);
                        return;
                    }
                    if let Ok(mut receipt) = self.replicas[slot].tick() {
                        let _ = receipt.wait().await;
                    }
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("surviving majority elected a successor primary");
        elected.unwrap()
    }

    async fn finish(mut self) {
        for forward in &mut self.forwards {
            if let Some(forward) = forward.take() {
                forward.finish().await;
            }
        }
        for (owner, replica) in self.owners.iter().zip(&self.replicas) {
            if owner.is_some() {
                replica.retire();
            }
        }
        for owner in &mut self.owners {
            if let Some(owner) = owner.take() {
                timeout(WAIT, owner)
                    .await
                    .expect("replica owner joined in time")
                    .expect("replica owner did not panic");
            }
        }
    }
}

async fn wait_for(label: &str, condition: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !condition() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {label}"));
}

fn queue_request(namespace: &str, path: &str) -> CreateEntityRequest {
    CreateEntityRequest {
        namespace: namespace.into(),
        address: EntityAddress::Entity { path: path.into() },
        kind: EntityKind::Queue,
        options: EntityOptions::default(),
    }
}

fn topic_request(namespace: &str, path: &str) -> CreateEntityRequest {
    CreateEntityRequest {
        namespace: namespace.into(),
        address: EntityAddress::Entity { path: path.into() },
        kind: EntityKind::Topic,
        options: EntityOptions::default(),
    }
}

fn subscription_request(namespace: &str, topic: &str, name: &str) -> CreateEntityRequest {
    CreateEntityRequest {
        namespace: namespace.into(),
        address: EntityAddress::Subscription {
            topic: topic.into(),
            name: name.into(),
        },
        kind: EntityKind::Subscription,
        options: EntityOptions::default(),
    }
}

fn send_command(id: &str) -> CommandKind {
    CommandKind::Send {
        message_id: id.into(),
        body: b"routing-fence".to_vec(),
        time_to_live_millis: None,
        session_id: None,
        scheduled_enqueue_at: None,
        envelope: None,
    }
}

async fn stop_broker(broker: Broker) {
    tokio::task::spawn_blocking(move || drop(broker))
        .await
        .expect("broker stopped cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deadline_and_pre_admission_cancellation_propagate_across_ingress_queue_and_forwarding()
-> TestResult {
    let cluster = ReplicatedCluster::start(1_000, 300).await;
    cluster.wait_for_leader(0).await;

    let namespace = NamespaceName::new("tenant")?;
    let queue = EntityPath::new("orders")?;
    let leader_broker = Broker::spawn_replicated(cluster.forward_router(0), Handle::current());
    let follower_broker = Broker::spawn_replicated(cluster.forward_router(1), Handle::current());
    let leader_handle = leader_broker.handle();
    let follower_handle = follower_broker.handle();
    let follower_admin = AdminService::new(namespace.clone(), follower_handle.clone());

    // Live follower-ingress mutation forwards cleanly over loopback to voter 1.
    follower_admin
        .create(queue_request("tenant", "orders"))
        .await?;
    let samples_before = cluster.total_samples();
    let ordinal_before = cluster.replicas[0].status().applied_ordinal;
    assert_eq!(cluster.clocks[0].samples(), 1);
    assert_eq!(cluster.clocks[1].samples(), 0);
    assert_eq!(cluster.clocks[2].samples(), 0);

    // Expired RequestControl refuses pre-admission across every broker/admin/protocol path.
    let expired = RequestControl::with_deadline(Instant::now() - Duration::from_millis(1));
    assert_eq!(
        follower_handle
            .submit_with_control(
                namespace.clone(),
                EntityPath::new("expired-q")?,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                expired.clone(),
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
    );
    assert_eq!(
        follower_handle
            .bind_entity_with_control(namespace.clone(), queue.clone(), expired.clone())
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
    );
    assert_eq!(
        follower_handle
            .ready_sequences_with_control(namespace.clone(), queue.clone(), 4, expired.clone())
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
    );
    assert_eq!(
        with_request_control(
            expired.clone(),
            follower_admin.get(GetEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Entity {
                    path: "orders".into(),
                },
            }),
        )
        .await,
        Err(ServiceError::Backend(SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unavailable)
        ))),
    );
    assert_eq!(
        with_request_control(
            expired.clone(),
            follower_admin.create(queue_request("tenant", "expired-admin")),
        )
        .await,
        Err(ServiceError::Backend(SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unavailable)
        ))),
    );
    assert_eq!(
        ProtocolBroker::submit_with_control(
            &follower_handle,
            namespace.clone(),
            EntityPath::new("expired-amqp")?,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            expired,
        )
        .await,
        Err(BrokerRejection::QuorumUnavailable),
    );

    // Pre-admission cancellation refuses cleanly across async, protocol, and blocking paths.
    let cancelled = RequestControl::with_deadline(Instant::now() + WAIT);
    assert!(cancelled.cancel_before_admission());
    assert_eq!(
        follower_handle
            .submit_with_control(
                namespace.clone(),
                EntityPath::new("cancelled-q")?,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                cancelled.clone(),
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
    );
    assert_eq!(
        ProtocolBroker::submit_with_control(
            &follower_handle,
            namespace.clone(),
            EntityPath::new("cancelled-amqp")?,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            cancelled.clone(),
        )
        .await,
        Err(BrokerRejection::RequestRetired),
    );
    assert_eq!(
        ProtocolBroker::bind_entity_with_control(
            &follower_handle,
            namespace.clone(),
            queue.clone(),
            cancelled.clone(),
        )
        .await,
        Err(BrokerRejection::RequestRetired),
    );
    let blocking_handle = follower_handle.clone();
    let blocking_ns = namespace.clone();
    let blocking_cancel = cancelled.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            blocking_handle.submit_blocking_with_control(
                blocking_ns.clone(),
                EntityPath::new("cancelled-blocking").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                blocking_cancel.clone(),
            ),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            ))),
        );
        assert_eq!(
            blocking_handle.last_applied_blocking_with_control(blocking_cancel.clone()),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            ))),
        );
        assert_eq!(
            blocking_handle.queues_after_blocking_with_control(None, 4, blocking_cancel.clone()),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            ))),
        );
        assert_eq!(
            blocking_handle.topics_after_blocking_with_control(None, 4, blocking_cancel),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            ))),
        );
    })
    .await?;

    assert_eq!(
        cluster.total_samples(),
        samples_before,
        "expired/cancelled pre-admission requests must never sample a primary clock"
    );
    assert_eq!(
        cluster.replicas[0].status().applied_ordinal,
        ordinal_before,
        "expired/cancelled pre-admission requests must never append a Raft entry"
    );

    // Native TLS gRPC ingress parses grpc-timeout pre-admission and forwards live requests.
    let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec!["localhost".into()])?;
    let tls = protocol_amqp::tls_server_config(
        cert.pem().as_bytes(),
        key_pair.serialize_pem().as_bytes(),
    )?;
    let config = AdminTlsConfig::new(
        tls,
        JwtPolicy::from_json(&policy().to_string())?,
        ResourceScope::parse(ROOT)?,
    )?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let admin_addr = socket.local_addr()?;
    let mut admin_listener = AdminListenerService::new(
        socket,
        config,
        follower_handle.clone(),
        namespace.clone(),
        WAIT,
    );
    let admin_retire = admin_listener.retirement_handle();
    let admin_task = tokio::spawn(async move {
        admin_listener.serve().await;
        admin_listener.finish().await;
    });

    let mut rpc = client(admin_addr, &cert.pem(), "localhost").await?;
    let token = sign(claims("operator"));

    let mut zero_timeout = request(
        wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "zero-timeout".into(),
            kind: wire::EntityKind::Queue as i32,
            ..Default::default()
        },
        &token,
    );
    zero_timeout
        .metadata_mut()
        .insert("grpc-timeout", "0m".parse()?);
    let expired_rpc = rpc.create_entity(zero_timeout).await.unwrap_err();
    assert!(
        matches!(
            expired_rpc.code(),
            tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
        ),
        "zero grpc-timeout must fail pre-admission without committing, got {expired_rpc:?}"
    );

    let mut bad_timeout = request(list(), &token);
    bad_timeout
        .metadata_mut()
        .insert("grpc-timeout", "not-a-timeout".parse()?);
    let malformed_rpc = rpc.list_entities(bad_timeout).await.unwrap_err();
    assert_eq!(malformed_rpc.code(), tonic::Code::InvalidArgument);
    assert_eq!(malformed_rpc.message(), "invalid grpc-timeout header");

    assert_eq!(cluster.total_samples(), samples_before);
    assert_eq!(cluster.replicas[0].status().applied_ordinal, ordinal_before);

    let mut bounded = request(
        wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "via-grpc".into(),
            kind: wire::EntityKind::Queue as i32,
            ..Default::default()
        },
        &token,
    );
    bounded.metadata_mut().insert("grpc-timeout", "5S".parse()?);
    rpc.create_entity(bounded).await?;

    let leader_admin = AdminService::new(namespace, leader_handle);
    let fetched = leader_admin
        .get(GetEntityRequest {
            namespace: "tenant".into(),
            address: EntityAddress::Entity {
                path: "via-grpc".into(),
            },
        })
        .await?;
    assert_eq!(fetched.path.as_str(), "via-grpc");

    admin_retire.request();
    timeout(WAIT, admin_task).await??;
    stop_broker(follower_broker).await;
    stop_broker(leader_broker).await;
    cluster.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_clock_regression_refused_floor_successor_failover_and_zero_stamp_reads()
-> TestResult {
    let mut cluster = ReplicatedCluster::start(2_000, 300).await;
    cluster.wait_for_leader(0).await;

    let namespace = NamespaceName::new("tenant")?;
    let queue = EntityPath::new("orders")?;
    // Follower ingress voter 2 routes to whichever primary is elected.
    let broker = Broker::spawn_replicated(cluster.local_router(2), Handle::current());
    let handle = broker.handle();
    let admin = AdminService::new(namespace.clone(), handle.clone());

    admin.create(queue_request("tenant", "orders")).await?;
    assert_eq!(cluster.clocks[0].samples(), 1);
    assert_eq!(cluster.clocks[1].samples(), 0);
    assert_eq!(cluster.clocks[2].samples(), 0);

    let last_applied = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || handle.last_applied_blocking()
    })
    .await??;
    assert_eq!(last_applied, Timestamp::from_millis(2_000));

    // Advance primary clock and submit a refused duplicate create. Domain
    // last_applied_time stays at 2_000, while the retained applied-original
    // floor advances to 5_000.
    cluster.clocks[0].set(5_000);
    assert_eq!(
        handle
            .submit(
                namespace.clone(),
                queue.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::QueueAlreadyExists
        ))),
    );
    assert_eq!(cluster.clocks[0].samples(), 2);
    let last_applied = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || handle.last_applied_blocking()
    })
    .await??;
    assert_eq!(
        last_applied,
        Timestamp::from_millis(2_000),
        "a refused original does not move domain last_applied_time"
    );

    // Regression within 500ms clamps upward to the 5_000 floor.
    cluster.clocks[0].set(4_600);
    admin.create(queue_request("tenant", "clamped")).await?;
    let last_applied = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || handle.last_applied_blocking()
    })
    .await??;
    assert_eq!(last_applied, Timestamp::from_millis(5_000));

    // Regression exceeding 500ms is refused before append.
    cluster.clocks[0].set(4_499);
    let ordinal_before = cluster.replicas[0].status().applied_ordinal;
    let regressed = handle
        .submit(
            namespace.clone(),
            EntityPath::new("regressed")?,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        regressed,
        SubmitError::Propose(ProposeError::Primary(PrimaryError::ClockRegression {
            now: Timestamp::from_millis(4_499),
            floor: Timestamp::from_millis(5_000),
            allowed_millis: 500,
        })),
    );
    assert_eq!(
        classify_admin_error(&regressed),
        BackendErrorKind::FailedPrecondition
    );
    assert_eq!(
        cluster.replicas[0].status().applied_ordinal,
        ordinal_before,
        "clock regression refusal must not append a Raft entry"
    );

    // True consistent reads never sample any voter clock and never move the floor.
    for clock in &cluster.clocks {
        clock.set(9_000);
    }
    let samples_before_reads = cluster.total_samples();
    let _ = admin
        .get(GetEntityRequest {
            namespace: "tenant".into(),
            address: EntityAddress::Entity {
                path: "orders".into(),
            },
        })
        .await?;
    let _ = admin
        .list(ListEntitiesRequest {
            namespace: "tenant".into(),
            kind: AdminCatalogKind::Queues,
            continuation: None,
            limit: 10,
        })
        .await?;
    let _ = handle.bind_entity(namespace.clone(), queue.clone()).await?;
    let _ = handle
        .ready_sequences(namespace.clone(), queue.clone(), 8)
        .await?;
    tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || {
            handle.queues_after_blocking(None, 8).unwrap();
            handle.topics_after_blocking(None, 8).unwrap();
            handle.last_applied_blocking().unwrap();
        }
    })
    .await?;
    assert_eq!(
        cluster.total_samples(),
        samples_before_reads,
        "true reads must never sample any clock"
    );

    // Advance the retained floor to 6_000 via another refused original, then
    // fail over to a surviving primary whose clock is more than 500ms behind
    // that retained floor.
    cluster.clocks[0].set(6_000);
    assert_eq!(
        handle
            .submit(
                namespace.clone(),
                queue,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::QueueAlreadyExists
        ))),
    );
    cluster.clocks[1].set(5_499);
    cluster.clocks[2].set(5_499);
    let successor = cluster.failover_from(0).await;
    let other_survivor = if successor == 1 { 2 } else { 1 };
    assert_eq!(cluster.clocks[other_survivor].samples(), 0);

    let failover_regressed = handle
        .submit(
            namespace.clone(),
            EntityPath::new("after-failover-regressed")?,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        failover_regressed,
        SubmitError::Propose(ProposeError::Primary(PrimaryError::ClockRegression {
            now: Timestamp::from_millis(5_499),
            floor: Timestamp::from_millis(6_000),
            allowed_millis: 500,
        })),
    );
    assert_eq!(cluster.clocks[other_survivor].samples(), 0);

    cluster.clocks[successor].set(5_600);
    admin
        .create(queue_request("tenant", "after-failover-clamped"))
        .await?;
    let last_applied = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || handle.last_applied_blocking()
    })
    .await??;
    assert_eq!(last_applied, Timestamp::from_millis(6_000));

    cluster.clocks[successor].set(6_500);
    admin
        .create(queue_request("tenant", "after-failover-fresh"))
        .await?;
    let last_applied = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || handle.last_applied_blocking()
    })
    .await??;
    assert_eq!(last_applied, Timestamp::from_millis(6_500));
    assert_eq!(cluster.clocks[other_survivor].samples(), 0);

    stop_broker(broker).await;
    cluster.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consistent_reads_cursors_per_page_failover_probes_unsupported_surfaces_and_minority_refusal()
-> TestResult {
    let mut cluster = ReplicatedCluster::start(1_000, 300).await;
    cluster.wait_for_leader(0).await;

    let namespace = NamespaceName::new("tenant")?;
    let foreign = NamespaceName::new("other")?;
    let broker = Broker::spawn_replicated(cluster.local_router(2), Handle::current());
    let handle = broker.handle();
    let admin = AdminService::new(namespace.clone(), handle.clone());

    for name in ["alpha", "beta", "gamma"] {
        admin.create(queue_request("tenant", name)).await?;
    }
    for name in ["events-a", "events-b"] {
        admin.create(topic_request("tenant", name)).await?;
    }
    admin
        .create(subscription_request("tenant", "events-a", "sub-1"))
        .await?;

    // GetEntity across queue, topic, subscription, absent, and foreign namespace.
    assert_eq!(
        admin
            .get(GetEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Entity {
                    path: "alpha".into(),
                },
            })
            .await?
            .path
            .as_str(),
        "alpha"
    );
    assert_eq!(
        admin
            .get(GetEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Entity {
                    path: "events-a".into(),
                },
            })
            .await?
            .path
            .as_str(),
        "events-a"
    );
    assert_eq!(
        admin
            .get(GetEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Subscription {
                    topic: "events-a".into(),
                    name: "sub-1".into(),
                },
            })
            .await?
            .path
            .as_str(),
        "events-a/subscriptions/sub-1"
    );
    assert!(matches!(
        admin
            .get(GetEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Entity {
                    path: "missing".into(),
                },
            })
            .await,
        Err(ServiceError::NotFound { .. })
    ));
    assert!(matches!(
        admin
            .get(GetEntityRequest {
                namespace: "other".into(),
                address: EntityAddress::Entity {
                    path: "alpha".into(),
                },
            })
            .await,
        Err(ServiceError::ForeignNamespace { .. })
    ));

    // Paginated ListEntities, malformed & cross-kind cursor rejection, and per-page leader change.
    let page1 = admin
        .list(ListEntitiesRequest {
            namespace: "tenant".into(),
            kind: AdminCatalogKind::Queues,
            continuation: None,
            limit: 2,
        })
        .await?;
    let page1_names: Vec<_> = page1.entities.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(page1_names, vec!["alpha", "beta"]);
    let token = page1
        .continuation
        .clone()
        .expect("page 1 must emit a continuation cursor");

    assert_eq!(
        admin
            .list(ListEntitiesRequest {
                namespace: "tenant".into(),
                kind: AdminCatalogKind::Queues,
                continuation: Some(b"not-a-valid-cursor".to_vec()),
                limit: 2,
            })
            .await,
        Err(ServiceError::Catalog(AdminCatalogError::InvalidCursor)),
    );
    assert_eq!(
        admin
            .list(ListEntitiesRequest {
                namespace: "tenant".into(),
                kind: AdminCatalogKind::Topics,
                continuation: Some(token.clone()),
                limit: 2,
            })
            .await,
        Err(ServiceError::Catalog(
            AdminCatalogError::CursorScopeMismatch
        )),
    );

    // Switch leaders between page 1 and page 2: page 2 remains consistent under the successor.
    let successor = cluster.failover_from(0).await;
    let page2 = admin
        .list(ListEntitiesRequest {
            namespace: "tenant".into(),
            kind: AdminCatalogKind::Queues,
            continuation: Some(token),
            limit: 2,
        })
        .await?;
    let page2_names: Vec<_> = page2.entities.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(page2_names, vec!["gamma"]);
    assert_eq!(page2.continuation, None);

    // Ready-sequences probe acquires no locks, samples zero clocks, and enforces bounds.
    let alpha = EntityPath::new("alpha")?;
    let alpha_binding = handle.bind_entity(namespace.clone(), alpha.clone()).await?;
    handle
        .submit_bound(alpha_binding.clone(), send_command("m1"))
        .await?;
    handle
        .submit_bound(alpha_binding.clone(), send_command("m2"))
        .await?;

    let samples_before_probe = cluster.total_samples();
    assert_eq!(
        handle
            .ready_sequences(namespace.clone(), alpha.clone(), 8)
            .await?,
        vec![SequenceNumber::new(1), SequenceNumber::new(2)]
    );
    assert_eq!(cluster.total_samples(), samples_before_probe);
    for invalid_limit in [0, MAX_READY_SEQUENCES + 1] {
        assert_eq!(
            handle
                .ready_sequences(namespace.clone(), alpha.clone(), invalid_limit)
                .await,
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::InvalidRead
            ))),
        );
    }
    let CommandOutcome::Received(Some(delivery)) = handle
        .submit_bound(
            alpha_binding.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
        )
        .await?
    else {
        panic!("expected sequence 1 to remain unlocked after ready_sequences probe");
    };
    assert_eq!(delivery.sequence, SequenceNumber::new(1));

    // Timer entity listing keeps queue/topic cursors distinct and enforces namespace & page bounds.
    tokio::task::spawn_blocking({
        let handle = handle.clone();
        let foreign = foreign.clone();
        let alpha = alpha.clone();
        move || {
            let mut paginated_queues = Vec::new();
            let mut cursor = None;
            loop {
                let page = handle.queues_after_blocking(cursor.as_ref(), 2).unwrap();
                assert!(page.len() <= 2);
                if page.is_empty() {
                    break;
                }
                if let Some(prev) = cursor.as_ref() {
                    assert!(page[0] > *prev, "timer queue cursor must advance strictly");
                }
                cursor = page.last().cloned();
                paginated_queues.extend(page.into_iter().map(|(_, path)| path.to_string()));
            }
            assert!(
                paginated_queues.len() >= 4,
                "expected multiple timer queue pages including DLQs, got {paginated_queues:?}"
            );
            for expected in [
                "alpha",
                "alpha/$deadletterqueue",
                "beta",
                "gamma",
                "events-a/subscriptions/sub-1",
            ] {
                assert!(
                    paginated_queues.iter().any(|path| path == expected),
                    "missing {expected} from paginated timer queues {paginated_queues:?}"
                );
            }

            let topics = handle.topics_after_blocking(None, 8).unwrap();
            let topic_names: Vec<_> = topics.iter().map(|(_, p)| p.as_str()).collect();
            assert_eq!(topic_names, vec!["events-a", "events-b"]);

            let foreign_cursor = (foreign, alpha);
            assert_eq!(
                handle.queues_after_blocking(Some(&foreign_cursor), 2),
                Err(SubmitError::Propose(ProposeError::Primary(
                    PrimaryError::WrongNamespace
                ))),
            );
            assert_eq!(
                handle.queues_after_blocking(None, MAX_TIMER_ENTITY_PAGE + 1),
                Err(SubmitError::Propose(ProposeError::Primary(
                    PrimaryError::InvalidRead
                ))),
            );
            assert_eq!(
                handle.topics_after_blocking(None, MAX_TIMER_ENTITY_PAGE + 1),
                Err(SubmitError::Propose(ProposeError::Primary(
                    PrimaryError::InvalidRead
                ))),
            );
        }
    })
    .await?;

    // Unsupported surfaces refuse explicitly on the replicated BrokerHandle.
    assert!(!ProtocolBroker::supports_queue_transactions(&handle));
    assert!(matches!(
        ProtocolBroker::validate_queue_transaction_binding(&handle, alpha_binding.clone()).await,
        Err(BrokerRejection::InvalidRequest(_))
    ));
    let tx = QueueTransaction::new(
        alpha_binding.clone(),
        vec![TransactionOperation::Send {
            message_id: "tx-1".into(),
            body: b"nope".to_vec(),
            time_to_live_millis: None,
        }],
    )?;
    assert!(matches!(
        ProtocolBroker::submit_queue_transaction(&handle, tx).await,
        Err(BrokerRejection::InvalidRequest(_))
    ));

    let lifecycle_admin = AdminService::new(namespace.clone(), handle.clone())
        .with_lifecycle_epoch([7; LIFECYCLE_EPOCH_BYTES]);
    let lifecycle_req = EntityLifecycleRequest {
        namespace: "tenant".into(),
        address: EntityAddress::Entity {
            path: "alpha".into(),
        },
        kind: EntityKind::Queue,
    };
    assert_eq!(
        lifecycle_admin
            .update(
                lifecycle_req.clone(),
                EntityUpdateOptions {
                    max_delivery_count: Some(5),
                    ..Default::default()
                },
            )
            .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        )),
    );
    assert_eq!(
        lifecycle_admin.generation(lifecycle_req.clone()).await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        )),
    );
    assert_eq!(
        lifecycle_admin
            .delete(
                lifecycle_req,
                EntityGeneration {
                    generation: 1,
                    listener_epoch: [7; LIFECYCLE_EPOCH_BYTES],
                },
            )
            .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        )),
    );
    assert_eq!(
        handle
            .admin_retire(EntityBindingKind::Queue, alpha_binding.clone())
            .await,
        Err(RetirementError::Unsupported),
    );
    let events_a = EntityPath::new("events-a")?;
    let sub_name = SubscriptionName::new("sub-1")?;
    let sub_path = events_a.subscription(&sub_name)?;
    let events_a_binding = handle
        .bind_entity(namespace.clone(), events_a.clone())
        .await?;
    assert_eq!(
        QueueDeleteBackend::bind_queue_delete(&handle, namespace.clone(), alpha.clone()).await,
        Err(Refusal::Unsupported),
    );
    assert_eq!(
        SubscriptionDeleteBackend::bind_subscription_delete(&handle, namespace.clone(), sub_path)
            .await,
        Err(Refusal::Unsupported),
    );
    assert_eq!(
        TopicDeleteBackend::retire_topic(&handle, events_a_binding).await,
        Err(Refusal::Unsupported),
    );
    assert_eq!(
        QueueBackend::write_queue(
            &handle,
            namespace.clone(),
            EntityPath::new("atom-q")?,
            QueueWrite::Create(QueueConfig::default()),
        )
        .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        )),
    );
    assert_eq!(
        TopicBackend::write_topic(
            &handle,
            namespace.clone(),
            EntityPath::new("atom-t")?,
            TopicWrite::Create(TopicConfig::default()),
        )
        .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        )),
    );
    assert_eq!(
        SubscriptionBackend::write_subscription(
            &handle,
            namespace.clone(),
            events_a.clone(),
            SubscriptionName::new("atom-s")?,
            SubscriptionWrite::Create {
                config: SubscriptionConfig::default(),
                initial_sql: None,
            },
        )
        .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        )),
    );
    assert_eq!(
        RuleReadBackend::read_rules(
            &handle,
            namespace.clone(),
            events_a.clone(),
            sub_name.clone(),
            RuleQuery::List { skip: 0, limit: 10 },
        )
        .await,
        Err(Refusal::Unsupported),
    );
    assert_eq!(
        RuleWriteBackend::mutate_rule(
            &handle,
            namespace.clone(),
            events_a,
            sub_name,
            RuleMutation::Delete(RuleName::new("custom")?),
        )
        .await,
        Err(Refusal::Unsupported),
    );

    // Minority refusal: retire the other surviving replica so only one voter remains.
    let other_survivor = if successor == 1 { 2 } else { 1 };
    cluster.retire_node(other_survivor).await;

    let short = || RequestControl::with_deadline(Instant::now() + Duration::from_millis(250));
    assert_eq!(
        with_request_control(
            short(),
            admin.get(GetEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Entity {
                    path: "alpha".into(),
                },
            }),
        )
        .await,
        Err(ServiceError::Backend(SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unavailable)
        ))),
    );
    assert_eq!(
        with_request_control(
            short(),
            admin.list(ListEntitiesRequest {
                namespace: "tenant".into(),
                kind: AdminCatalogKind::Queues,
                continuation: None,
                limit: 4,
            }),
        )
        .await,
        Err(ServiceError::Backend(SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unavailable)
        ))),
    );
    assert_eq!(
        handle
            .bind_entity_with_control(namespace.clone(), alpha.clone(), short())
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
    );
    assert_eq!(
        handle
            .ready_sequences_with_control(namespace, alpha, 4, short())
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
    );
    tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || {
            let short =
                || RequestControl::with_deadline(Instant::now() + Duration::from_millis(250));
            assert_eq!(
                handle.queues_after_blocking_with_control(None, 4, short()),
                Err(SubmitError::Propose(ProposeError::Primary(
                    PrimaryError::Unavailable
                ))),
            );
            assert_eq!(
                handle.topics_after_blocking_with_control(None, 4, short()),
                Err(SubmitError::Propose(ProposeError::Primary(
                    PrimaryError::Unavailable
                ))),
            );
            assert_eq!(
                handle.last_applied_blocking_with_control(short()),
                Err(SubmitError::Propose(ProposeError::Primary(
                    PrimaryError::Unavailable
                ))),
            );
        }
    })
    .await?;

    stop_broker(broker).await;
    cluster.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adverse_classification_and_orderly_replicated_shutdown_sequence() -> TestResult {
    // Adverse classification boundaries stay distinct between pre-admission
    // unavailability, post-handoff ambiguity, clock regression, and invalid reads.
    assert_eq!(
        classify_admin_error(&SubmitError::BrokerStopped),
        BackendErrorKind::Unavailable
    );
    assert_eq!(
        classify_admin_error(&SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        ))),
        BackendErrorKind::Unavailable
    );
    assert_eq!(
        classify_admin_error(&SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unknown
        ))),
        BackendErrorKind::MutationOutcomeUnknown
    );
    assert_eq!(
        classify_admin_error(&SubmitError::Propose(ProposeError::Primary(
            PrimaryError::ClockRegression {
                now: Timestamp::from_millis(100),
                floor: Timestamp::from_millis(1_000),
                allowed_millis: 500,
            }
        ))),
        BackendErrorKind::FailedPrecondition
    );
    for invalid in [
        PrimaryError::WrongNamespace,
        PrimaryError::InvalidRead,
        PrimaryError::UnstagedReceiveDelete,
    ] {
        assert_eq!(
            classify_admin_error(&SubmitError::Propose(ProposeError::Primary(invalid))),
            BackendErrorKind::InvalidArgument
        );
    }

    let cluster = ReplicatedCluster::start(1_000, 300).await;
    cluster.wait_for_leader(0).await;

    let namespace = NamespaceName::new("tenant")?;
    let queue = EntityPath::new("orders")?;
    let broker = Broker::spawn_replicated(cluster.forward_router(1), Handle::current());
    let handle = broker.handle();

    let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec!["localhost".into()])?;
    let tls = protocol_amqp::tls_server_config(
        cert.pem().as_bytes(),
        key_pair.serialize_pem().as_bytes(),
    )?;
    let admin_config = AdminTlsConfig::new(
        tls,
        JwtPolicy::from_json(&policy().to_string())?,
        ResourceScope::parse(ROOT)?,
    )?;
    let admin_socket = TcpListener::bind("127.0.0.1:0").await?;
    let admin_addr = admin_socket.local_addr()?;
    let mut admin = AdminListenerService::new(
        admin_socket,
        admin_config,
        handle.clone(),
        namespace.clone(),
        WAIT,
    );
    let admin_retire = admin.retirement_handle();

    let amqp_socket = TcpListener::bind("127.0.0.1:0").await?;
    let mut amqp =
        AmqpListener::new(handle.clone(), namespace.clone()).into_tcp_service(amqp_socket);
    let amqp_retire = amqp.retirement_handle();

    let mut timer = Some(TimerThread::spawn(
        handle.clone(),
        Duration::from_millis(25),
    )?);
    let trigger = ShutdownTrigger::default();
    let serving = tokio::spawn(async move {
        serve_transports(&mut amqp, Some(&mut admin), &trigger).await;
        (amqp, admin, trigger)
    });

    // Live replicated service works over follower loopback ingress.
    let mut rpc = client(admin_addr, &cert.pem(), "localhost").await?;
    let token = sign(claims("operator"));
    rpc.create_entity(request(
        wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "orders".into(),
            kind: wire::EntityKind::Queue as i32,
            ..Default::default()
        },
        &token,
    ))
    .await?;
    rpc.list_entities(request(list(), &token)).await?;

    // Unstaged ReceiveAndDelete is refused cleanly over loopback forwarding.
    let binding = handle.bind_entity(namespace.clone(), queue.clone()).await?;
    assert_eq!(
        handle
            .submit_bound(
                binding.clone(),
                CommandKind::Receive {
                    mode: ReceiveMode::ReceiveAndDelete,
                    lock_duration_millis: None,
                    session: None,
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::UnstagedReceiveDelete
        ))),
    );
    assert!(matches!(
        ProtocolBroker::submit_bound(
            &handle,
            binding,
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        )
        .await,
        Err(BrokerRejection::InvalidRequest(_))
    ));

    // Orderly shutdown: retire client listeners -> drain protocol -> stop timer ->
    // stop broker while replicas are live -> drain forwarding -> retire replicas.
    amqp_retire.request();
    admin_retire.request();
    let (mut amqp, mut admin, trigger) = timeout(WAIT, serving).await??;

    let denied = rpc
        .list_entities(request(list(), &token))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::Unavailable);
    assert_eq!(denied.message(), "administration is retiring");

    let mut broker = Some(broker);
    let budget = ShutdownBudget::new(trigger.started().unwrap_or_else(Instant::now), WAIT);
    let exit = shut_down_with_admin(
        &budget,
        &mut amqp,
        Some(&mut admin),
        &mut timer,
        &mut broker,
    )
    .await?;
    assert!(matches!(exit, Some(AmqpListenerExit::Complete(Ok(())))));
    assert!(timer.is_none(), "timer must stop before broker");
    assert!(broker.is_none(), "broker must stop while replicas are live");

    assert_eq!(
        handle.bind_entity(namespace.clone(), queue.clone()).await,
        Err(SubmitError::BrokerStopped)
    );
    assert_eq!(
        handle
            .submit(
                namespace,
                queue,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await,
        Err(SubmitError::BrokerStopped)
    );

    // Forwarding owners drain before replica owners retire.
    cluster.finish().await;
    Ok(())
}
