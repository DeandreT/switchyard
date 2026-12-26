//! Quorum-checked forwarding placement, same- and cross-placement routing over
//! independent three-voter Fjall Raft groups, stale authority & leader-failover
//! term fencing, quota ownership, acknowledged completion, and strict refusal
//! of cross-placement atomic transaction planning (#40 / #513).

#![recursion_limit = "256"]

#[path = "forwarding_placement/delivery_worker.rs"]
mod delivery_worker;
#[path = "../src/consensus/driver/application/protected/tests/endpoints.rs"]
mod leases;
#[path = "forwarding_placement/namespace_leases.rs"]
mod namespace_leases;
#[path = "forwarding_placement/source_outbox.rs"]
mod source_outbox;

use std::{
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use cluster::consensus::{
    ConsensusIdentity, FixedPlacement, ForwardingClusterError, ForwardingClusterPlacement,
    PlacementResolutionError, Voter,
    driver::{
        DriverOptions, Role,
        application::ApplicationLimits,
        primary::{PrimaryClock, PrimaryError, PrimaryOwner, PrimaryReplica, PrimaryRouter},
    },
    verify_atomic_transaction_scope,
};
use domain::{
    Command, CommandKind, DestinationAcknowledgement, DestinationCommitEffect,
    DestinationCommitProof, DestinationDeliveryOutcome, DestinationDeliveryStatus,
    DestinationQuotaCharge, DestinationRetryableRefusal, EntityBinding, EntityBindingKind,
    EntityPath, ForwardingAtomicityRequirement, ForwardingCompletionError,
    ForwardingDeliveryGuarantee, ForwardingDestinationRole, ForwardingPlacementError,
    ForwardingQuotaAccount, ForwardingQuotaError, ForwardingSide, ForwardingSourceRole,
    ForwardingTopology, NamespaceName, PlacementGroupTransaction, PlacementTransactionOperation,
    QueueCapacity, QueueConfig, SequenceNumber, SourceCompletionDecision, StateMachine,
    SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig, validate_transaction_amqp_bytes,
};
use futures_util::FutureExt;
use storage::{ConsensusFjallStore, MemoryStore, StateStore, WriteBatch};
use tokio::{
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(20);

fn deadline() -> Instant {
    Instant::now() + WAIT
}

fn tenant() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn path(value: &str) -> EntityPath {
    EntityPath::new(value).unwrap()
}

fn sub_name(value: &str) -> SubscriptionName {
    SubscriptionName::new(value).unwrap()
}

fn clean_amqp_message(id: &str, body: &[u8]) -> Vec<u8> {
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

fn transfer_annotated_amqp_message(annotation_key: &str, destination: &str) -> Vec<u8> {
    let key = annotation_key.as_bytes();
    let val = destination.as_bytes();
    let map_size = 1 + (2 + key.len()) + (2 + val.len());
    assert!(map_size <= 240);
    let mut out = Vec::with_capacity(map_size + 16);
    // MessageAnnotations section: descriptor 0x72, map8(size, count = 2), sym8(key), str8(val)
    out.extend_from_slice(&[
        0x00,
        0x53,
        0x72,
        0xC1,
        u8::try_from(map_size).unwrap(),
        2,
        0xA3,
        u8::try_from(key.len()).unwrap(),
    ]);
    out.extend_from_slice(key);
    out.extend_from_slice(&[0xA1, u8::try_from(val.len()).unwrap()]);
    out.extend_from_slice(val);
    // Data section: descriptor 0x75, vbin8(b"x")
    out.extend_from_slice(&[0x00, 0x53, 0x75, 0xA0, 1, b'x']);
    out
}

async fn wait_for(label: &str, condition: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !condition() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {label}"));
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

    fn samples(&self) -> u64 {
        self.samples.load(Ordering::SeqCst)
    }
}

enum StoreDirectory {
    // Keep the reservations with the stores across both kinds of reopen.
    Temporary {
        directory: tempfile::TempDir,
        _leases: [leases::Lease; 3],
    },
    #[cfg(unix)]
    Process(std::path::PathBuf),
}

impl StoreDirectory {
    fn path(&self) -> &Path {
        match self {
            Self::Temporary { directory, .. } => directory.path(),
            #[cfg(unix)]
            Self::Process(directory) => directory,
        }
    }
}

struct Graph {
    _directory: StoreDirectory,
    placement: ConsensusIdentity,
    replicas: [PrimaryReplica; 3],
    clocks: [Clock; 3],
    options: DriverOptions,
    owners: Vec<JoinHandle<PrimaryOwner>>,
    #[cfg(feature = "consensus-driver-testkit")]
    controls: [cluster::consensus::driver::testing::NetworkControl; 3],
}

impl Graph {
    async fn new(group: &str, namespace: NamespaceName, automatic: bool) -> Self {
        let leases = leases::reserve();
        let endpoints = leases.each_ref().map(leases::address);
        let directory = StoreDirectory::Temporary {
            directory: tempfile::tempdir().unwrap(),
            _leases: leases,
        };
        Self::start(directory, group, namespace, endpoints, automatic, true).await
    }

    async fn start(
        directory: StoreDirectory,
        group: &str,
        namespace: NamespaceName,
        endpoints: [SocketAddr; 3],
        automatic: bool,
        fresh: bool,
    ) -> Self {
        let placement = ConsensusIdentity::new(
            "forwarding-fixture".into(),
            group.into(),
            namespace,
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: endpoints[i],
            }),
        )
        .unwrap();
        let clocks = [Clock::new(1000), Clock::new(2000), Clock::new(9000)];
        let options = DriverOptions {
            tick_interval: automatic.then_some(Duration::from_millis(30)),
            election_ticks: if automatic { 300 } else { 10 },
            ..Default::default()
        };
        Self::bind(directory, placement, clocks, options, fresh).await
    }

    async fn bind(
        directory: StoreDirectory,
        placement: ConsensusIdentity,
        clocks: [Clock; 3],
        options: DriverOptions,
        fresh: bool,
    ) -> Self {
        let mut limits = ApplicationLimits {
            max_originals: 4,
            ..Default::default()
        };
        limits.original_bytes = 4 * limits.original_charge().unwrap();
        let mut replicas = Vec::new();
        let mut bound = Vec::new();
        #[cfg(feature = "consensus-driver-testkit")]
        let mut controls = Vec::new();
        for (i, clock) in clocks.iter().enumerate() {
            let path = directory.path().join(format!("store-{i}"));
            let (owner, replica) = PrimaryOwner::bind(
                placement.clone(),
                i as u64 + 1,
                options.clone(),
                limits,
                clock.primary(),
                fresh,
                || {
                    if fresh {
                        ConsensusFjallStore::open(path)
                    } else {
                        ConsensusFjallStore::reopen(path)
                    }
                },
            )
            .await
            .unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            controls.push(owner.network_control());
            replicas.push(replica);
            bound.push(owner);
        }
        let owners = bound
            .into_iter()
            .map(|mut owner| {
                tokio::spawn(async move {
                    owner.run().await;
                    owner
                })
            })
            .collect();
        Self {
            _directory: directory,
            placement,
            replicas: replicas.try_into().ok().unwrap(),
            clocks,
            options,
            owners,
            #[cfg(feature = "consensus-driver-testkit")]
            controls: controls.try_into().ok().unwrap(),
        }
    }

    fn router(&self, ingress: u64) -> PrimaryRouter {
        PrimaryRouter::new(self.placement.clone(), self.replicas.clone(), ingress).unwrap()
    }

    fn total_clock_samples(&self) -> u64 {
        self.clocks.iter().map(Clock::samples).sum()
    }

    fn leader_last_index(&self, slot: usize) -> u64 {
        self.replicas[slot].driver_status().observed_last
    }

    async fn elect(&self, slot: usize) {
        self.replicas[slot]
            .campaign()
            .unwrap()
            .wait()
            .await
            .unwrap();
        wait_for("elected leader applied current-term blank", || {
            let status = self.replicas[slot].driver_status();
            status.role == Role::Leader
                && status.applied != 0
                && status.applied == status.observed_last
        })
        .await;
    }

    async fn finish_into_owners(&mut self) -> Vec<PrimaryOwner> {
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
        let mut reopened_replicas = Vec::with_capacity(3);
        let mut reopened_owners = Vec::with_capacity(3);
        #[cfg(feature = "consensus-driver-testkit")]
        let mut reopened_controls = Vec::with_capacity(3);
        for owner in owners {
            let closed = owner.into_closed().ok().expect("finished owner closes");
            let (mut owner, replica) = closed.reopen().await.unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            reopened_controls.push(owner.network_control());
            reopened_replicas.push(replica);
            reopened_owners.push(tokio::spawn(async move {
                owner.run().await;
                owner
            }));
        }
        self.replicas = reopened_replicas.try_into().ok().unwrap();
        self.owners = reopened_owners;
        #[cfg(feature = "consensus-driver-testkit")]
        {
            self.controls = reopened_controls.try_into().ok().unwrap();
        }
    }

    async fn finish(&mut self) {
        let _ = self.finish_into_owners().await;
    }

    async fn cold_reopen(mut self) -> Self {
        let committed = self
            .replicas
            .iter()
            .map(|replica| replica.status().committed_raft)
            .max()
            .unwrap();
        self.wait_for_all_applied(committed).await;
        // Drop the backend and reconstruct each owner's Fjall handle from its
        // original directory. The closed-owner API reuses the live backend.
        self.finish().await;
        Self::bind(
            self._directory,
            self.placement,
            self.clocks,
            self.options,
            false,
        )
        .await
    }

    async fn wait_for_all_applied(&self, index: u64) {
        wait_for("every voter applied the committed prefix", || {
            self.replicas
                .iter()
                .all(|replica| replica.status().applied_raft >= index)
        })
        .await;
    }
}

/// Seed a stale generation-2 queue binding in an isolated local MemoryStore
/// without mutating any replicated consensus store.
fn stale_local_queue_binding(ns: &NamespaceName, entity: &EntityPath) -> EntityBinding {
    #[derive(serde::Serialize)]
    struct ExistingOwnerHead {
        generation: u64,
        kind: u8,
        retired: bool,
    }
    let local = StateMachine::new(MemoryStore::default());
    local
        .apply(&Command::new(
            ns.clone(),
            entity.clone(),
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
                domain::keys::entity_metadata(ns, entity),
                domain::codec::encode(&ExistingOwnerHead {
                    generation: 2,
                    kind: 0,
                    retired: false,
                })
                .unwrap(),
            ),
        )
        .unwrap();
    local.bind_entity(ns, entity).unwrap()
}

#[test]
fn forwarding_cluster_placement_ingress_and_identity_guards() {
    let ns = tenant();
    let foreign_ns = NamespaceName::new("foreign").unwrap();
    let make_voters = |base: u16| -> [Voter; 3] {
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: SocketAddr::from(([127, 0, 0, 1], base + i as u16)),
        })
    };

    let src = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-source".into(),
        ns.clone(),
        make_voters(19_500),
    )
    .unwrap();
    let dst = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-dest".into(),
        ns.clone(),
        make_voters(19_600),
    )
    .unwrap();
    let foreign = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-dest".into(),
        foreign_ns.clone(),
        make_voters(19_700),
    )
    .unwrap();
    let conflicting_voters = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-source".into(),
        ns.clone(),
        make_voters(19_800),
    )
    .unwrap();

    // Missing source or destination placement refuses before any quorum read.
    let missing_src =
        ForwardingClusterPlacement::resolve_ingress(&ns, None, Some(&dst)).unwrap_err();
    assert!(matches!(
        missing_src,
        ForwardingClusterError::Resolution {
            side: ForwardingSide::Source,
            source: PlacementResolutionError::MissingPlacement,
        }
    ));
    assert!(!missing_src.is_infrastructure_fault());
    assert!(missing_src.is_definite_non_admission());

    let missing_dst =
        ForwardingClusterPlacement::resolve_ingress(&ns, Some(&src), None).unwrap_err();
    assert!(matches!(
        missing_dst,
        ForwardingClusterError::Resolution {
            side: ForwardingSide::Destination,
            source: PlacementResolutionError::MissingPlacement,
        }
    ));

    // Foreign namespace refuses cleanly.
    assert!(matches!(
        ForwardingClusterPlacement::resolve_ingress(&ns, Some(&src), Some(&foreign)),
        Err(ForwardingClusterError::WrongNamespace)
    ));
    assert!(matches!(
        ForwardingClusterPlacement::resolve_ingress(&foreign_ns, Some(&src), Some(&dst)),
        Err(ForwardingClusterError::WrongNamespace)
    ));

    // Same (cluster, group, namespace) with different voters refuses as ConflictingGroupVoters.
    assert!(matches!(
        ForwardingClusterPlacement::resolve_ingress(&ns, Some(&src), Some(&conflicting_voters)),
        Err(ForwardingClusterError::ConflictingGroupVoters)
    ));

    // Same identity -> SamePlacement; distinct group in same namespace -> CrossPlacement.
    let same = ForwardingClusterPlacement::resolve_ingress(&ns, Some(&src), Some(&src)).unwrap();
    assert_eq!(same.topology(), ForwardingTopology::SamePlacement);
    assert_eq!(same.namespace(), &ns);

    let cross = ForwardingClusterPlacement::resolve_ingress(&ns, Some(&src), Some(&dst)).unwrap();
    assert_eq!(cross.topology(), ForwardingTopology::CrossPlacement);
    assert_eq!(cross.namespace(), &ns);
    assert_ne!(
        cross.source().fingerprint(),
        cross.destination().fingerprint()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_same_and_cross_placement_forwarding_over_two_three_voter_groups() {
    let ns = tenant();
    let mut source_graph = Graph::new("group-source", ns.clone(), true).await;
    let mut dest_graph = Graph::new("group-destination", ns.clone(), true).await;

    let result = std::panic::AssertUnwindSafe(async {
        source_graph.elect(0).await;
        dest_graph.elect(0).await;

        // Route via follower ingress (voter 3) on both groups to prove real follower routing.
        let src_router = source_graph.router(3);
        let dst_router = dest_graph.router(3);

        let src_orders = path("orders");
        let src_alt = path("archive");
        let src_session = path("sess-src");
        let src_finite = path("finite-src");
        let src_topic = path("events");
        let src_sub_name = sub_name("audit");
        let src_sub = src_topic.subscription(&src_sub_name).unwrap();

        let dst_orders = path("orders");
        let dst_topic = path("downstream-events");
        let dst_session_topic = path("session-events");
        let dst_sub_name = sub_name("sink");

        // Seed source group entities.
        src_router
            .propose(
                &ns,
                src_orders.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        max_message_bytes: 8_192,
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        src_router
            .propose(
                &ns,
                src_alt.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        max_message_bytes: 4_096,
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        src_router
            .propose(
                &ns,
                src_session.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        requires_session: true,
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        src_router
            .propose(
                &ns,
                src_finite.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        capacity: QueueCapacity::Finite {
                            max_size_bytes: 1024 * 1024,
                        },
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        src_router
            .propose(
                &ns,
                src_topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig {
                        max_message_bytes: 12_288,
                        ..TopicConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        src_router
            .propose(
                &ns,
                src_topic.clone(),
                CommandKind::CreateSubscription {
                    name: src_sub_name.clone(),
                    config: SubscriptionConfig::default(),
                },
                deadline(),
            )
            .await
            .unwrap();

        // Seed destination group entities (independent 3-voter Raft group!).
        dst_router
            .propose(
                &ns,
                dst_orders.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        max_message_bytes: 4_096,
                        ..QueueConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        dst_router
            .propose(
                &ns,
                dst_topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig {
                        max_message_bytes: 6_144,
                        ..TopicConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();
        dst_router
            .propose(
                &ns,
                dst_topic.clone(),
                CommandKind::CreateSubscription {
                    name: dst_sub_name,
                    config: SubscriptionConfig::default(),
                },
                deadline(),
            )
            .await
            .unwrap();
        dst_router
            .propose(
                &ns,
                dst_session_topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
                deadline(),
            )
            .await
            .unwrap();
        dst_router
            .propose(
                &ns,
                dst_session_topic.clone(),
                CommandKind::CreateSubscription {
                    name: sub_name("grouped"),
                    config: SubscriptionConfig {
                        requires_session: true,
                        ..SubscriptionConfig::default()
                    },
                },
                deadline(),
            )
            .await
            .unwrap();

        // Record clock samples and Raft log frontiers before all forwarding reads/plans.
        let src_clock_before = source_graph.total_clock_samples();
        let dst_clock_before = dest_graph.total_clock_samples();
        let src_last_before = source_graph.leader_last_index(0);
        let dst_last_before = dest_graph.leader_last_index(0);

        let same_placement =
            ForwardingClusterPlacement::same_placement(FixedPlacement::from_router(&src_router));
        let cross_placement = ForwardingClusterPlacement::new(
            FixedPlacement::from_router(&src_router),
            FixedPlacement::from_router(&dst_router),
        )
        .unwrap();
        assert_eq!(same_placement.topology(), ForwardingTopology::SamePlacement);
        assert_eq!(
            cross_placement.topology(),
            ForwardingTopology::CrossPlacement
        );

        // 1. Supported same-placement forwarding capture & planning.
        let q_src = same_placement
            .capture_source(
                &src_router,
                &ns,
                &src_orders,
                ForwardingSourceRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let q_alt_dst = same_placement
            .capture_destination(
                &src_router,
                &ns,
                &src_alt,
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let sub_src = same_placement
            .capture_source(
                &src_router,
                &ns,
                &src_sub,
                ForwardingSourceRole::Subscription,
                deadline(),
            )
            .await
            .unwrap();
        let dlq_src = same_placement
            .capture_source(
                &src_router,
                &ns,
                &src_orders,
                ForwardingSourceRole::QueueDeadLetter,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(
            dlq_src.dead_letter_shadow(),
            Some(&src_orders.dead_letter_queue().unwrap())
        );
        assert_eq!(sub_src.max_message_bytes(), 12_288);
        assert!(sub_src.parent_topic().is_some());

        let same_plan = same_placement
            .plan(
                &q_src,
                &q_alt_dst,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            )
            .unwrap();
        assert_eq!(same_plan.topology(), ForwardingTopology::SamePlacement);
        assert_eq!(
            same_plan.guarantee(),
            ForwardingDeliveryGuarantee::AtLeastOnceIdempotent
        );
        assert!(!same_plan.can_plan_as_atomic_transaction());
        same_plan.verify_routers(&src_router, &src_router).unwrap();

        // Same-placement self-forwarding (orders -> orders, sub -> parent topic) refuses.
        let src_orders_as_dst = same_placement
            .capture_destination(
                &src_router,
                &ns,
                &src_orders,
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        assert!(matches!(
            same_placement.plan(
                &q_src,
                &src_orders_as_dst,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            ),
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::SelfForwarding
            ))
        ));
        let src_topic_as_dst = same_placement
            .capture_destination(
                &src_router,
                &ns,
                &src_topic,
                ForwardingDestinationRole::Topic,
                deadline(),
            )
            .await
            .unwrap();
        assert!(matches!(
            same_placement.plan(
                &sub_src,
                &src_topic_as_dst,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            ),
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::SelfForwarding
            ))
        ));

        // 2. Supported cross-placement forwarding across TWO independent 3-voter groups!
        let cross_dst_q = cross_placement
            .capture_destination(
                &dst_router,
                &ns,
                &dst_orders,
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let cross_dst_t = cross_placement
            .capture_destination(
                &dst_router,
                &ns,
                &dst_topic,
                ForwardingDestinationRole::Topic,
                deadline(),
            )
            .await
            .unwrap();

        let cross_plan = cross_placement
            .plan(
                &q_src,
                &cross_dst_q,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            )
            .unwrap();
        assert_eq!(cross_plan.topology(), ForwardingTopology::CrossPlacement);
        assert_eq!(
            cross_plan.guarantee(),
            ForwardingDeliveryGuarantee::AtLeastOnceIdempotent
        );
        assert!(!cross_plan.can_plan_as_atomic_transaction());
        assert_eq!(cross_plan.quota().source().max_message_bytes(), 8_192);
        assert_eq!(cross_plan.quota().destination().max_message_bytes(), 4_096);
        cross_plan.verify_routers(&src_router, &dst_router).unwrap();
        // Swapped routers refuse.
        assert!(matches!(
            cross_plan.verify_routers(&dst_router, &src_router),
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::PlacementMismatch {
                    side: ForwardingSide::Source,
                }
            ))
        ));

        let sub_to_cross_topic = cross_placement
            .plan(
                &sub_src,
                &cross_dst_t,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            )
            .unwrap();
        assert_eq!(
            sub_to_cross_topic.topology(),
            ForwardingTopology::CrossPlacement
        );

        // Deadline tightening may only shorten, never extend; expired deadlines refuse cleanly.
        let now = Instant::now();
        let tightened = cross_plan
            .clone()
            .shorten_deadline(now + Duration::from_secs(1));
        assert!(tightened.deadline() <= cross_plan.deadline());
        let not_extended = tightened
            .clone()
            .shorten_deadline(now + Duration::from_secs(300));
        assert_eq!(not_extended.deadline(), tightened.deadline());
        assert!(matches!(
            cross_placement.plan(
                &q_src,
                &cross_dst_q,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                now,
            ),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::Primary(PrimaryError::Unavailable),
            })
        ));
        assert!(matches!(
            cross_placement
                .capture_source(
                    &src_router,
                    &ns,
                    &src_orders,
                    ForwardingSourceRole::Queue,
                    now,
                )
                .await,
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::Primary(PrimaryError::Unavailable),
            })
        ));

        // 3. STRICT refusal of cross-placement & forwarding atomic transaction planning.
        let cross_atomic = cross_placement
            .plan(
                &q_src,
                &cross_dst_q,
                ForwardingAtomicityRequirement::AtomicCommit,
                deadline(),
            )
            .unwrap_err();
        assert!(cross_atomic.is_cross_placement_atomicity_refusal());
        assert!(!cross_atomic.is_infrastructure_fault());
        assert!(cross_atomic.is_definite_non_admission());

        assert!(
            cross_placement
                .reject_atomic_transaction_planning(&src_router, &dst_router)
                .unwrap_err()
                .is_cross_placement_atomicity_refusal()
        );
        assert!(matches!(
            same_placement.reject_atomic_transaction_planning(&src_router, &src_router),
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::ForwardingAtomicityUnsupported
            ))
        ));

        let src_fixed = FixedPlacement::from_router(&src_router);
        let clean_amqp = clean_amqp_message("m1", b"hello");
        let via_amqp =
            transfer_annotated_amqp_message("com.microsoft:transfer-destination-address", "orders");
        assert!(
            verify_atomic_transaction_scope(
                &src_fixed,
                &src_router,
                &[q_src.authority(), cross_dst_q.authority()],
                &[&clean_amqp],
            )
            .unwrap_err()
            .is_cross_placement_atomicity_refusal()
        );
        assert!(matches!(
            verify_atomic_transaction_scope(
                &src_fixed,
                &src_router,
                &[q_src.authority()],
                &[&via_amqp],
            ),
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::ForwardingAtomicityUnsupported
            ))
        ));
        verify_atomic_transaction_scope(
            &src_fixed,
            &src_router,
            &[q_src.authority(), q_alt_dst.authority()],
            &[&clean_amqp],
        )
        .unwrap();

        // Fixed routing (#362/#536) does not authorize cross-group transaction submission.
        let src_only_tx = PlacementGroupTransaction::new(
            src_fixed.transaction_placement().clone(),
            vec![PlacementTransactionOperation::SendAmqp {
                authority: q_src.authority().clone(),
                bytes: clean_amqp,
            }],
        )
        .unwrap();
        let dst_fixed = FixedPlacement::from_router(&dst_router);
        assert!(matches!(
            dst_fixed
                .propose_transaction(&dst_router, src_only_tx, deadline())
                .await,
            Err(PlacementResolutionError::PlacementMismatch)
        ));

        // 4. Router mismatch, foreign namespace, shadow alias, subscription destination,
        //    unsupported profiles, and stale authority refusals.
        assert!(matches!(
            cross_placement
                .capture_source(
                    &dst_router,
                    &ns,
                    &src_orders,
                    ForwardingSourceRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::GroupMismatch,
            })
        ));
        assert!(matches!(
            cross_placement
                .capture_destination(
                    &dst_router,
                    &NamespaceName::new("foreign").unwrap(),
                    &dst_orders,
                    ForwardingDestinationRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::WrongNamespace)
        ));
        assert!(matches!(
            cross_placement
                .capture_source(
                    &src_router,
                    &ns,
                    &src_orders.dead_letter_queue().unwrap(),
                    ForwardingSourceRole::QueueDeadLetter,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::ShadowAlias {
                    side: ForwardingSide::Source,
                }
            ))
        ));
        assert!(matches!(
            cross_placement
                .capture_destination(
                    &dst_router,
                    &ns,
                    &src_sub,
                    ForwardingDestinationRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::IneligibleDestinationKind {
                    found: EntityBindingKind::Subscription,
                }
            ))
        ));
        assert!(matches!(
            cross_placement
                .capture_source(
                    &src_router,
                    &ns,
                    &src_session,
                    ForwardingSourceRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::UnsupportedProfile {
                    side: ForwardingSide::Source,
                }
            ))
        ));
        assert!(matches!(
            cross_placement
                .capture_source(
                    &src_router,
                    &ns,
                    &src_finite,
                    ForwardingSourceRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::UnsupportedProfile {
                    side: ForwardingSide::Source,
                }
            ))
        ));
        assert!(matches!(
            cross_placement
                .capture_destination(
                    &dst_router,
                    &ns,
                    &dst_session_topic,
                    ForwardingDestinationRole::Topic,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::UnsupportedProfile {
                    side: ForwardingSide::Destination,
                }
            ))
        ));

        // Stale generation-2 retained authority against live generation-1 entities refuses cleanly.
        let stale_src_auth = src_fixed
            .transaction_placement()
            .bind_authority(stale_local_queue_binding(&ns, &src_orders))
            .unwrap();
        let stale_dst_auth = dst_fixed
            .transaction_placement()
            .bind_authority(stale_local_queue_binding(&ns, &dst_orders))
            .unwrap();
        assert!(matches!(
            cross_placement
                .validate_source_authority(
                    &src_router,
                    &stale_src_auth,
                    ForwardingSourceRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::StaleAuthority {
                    side: ForwardingSide::Source,
                }
            ))
        ));
        assert!(matches!(
            cross_placement
                .validate_destination_authority(
                    &dst_router,
                    &stale_dst_auth,
                    ForwardingDestinationRole::Queue,
                    deadline(),
                )
                .await,
            Err(ForwardingClusterError::Placement(
                ForwardingPlacementError::StaleAuthority {
                    side: ForwardingSide::Destination,
                }
            ))
        ));

        // 5. Exercise source vs destination quota ownership and acknowledged completion.
        let plan = cross_plan.plan();
        let op_id = plan.operation_id(SequenceNumber::new(1)).unwrap();
        let op_id_2 = plan.operation_id(SequenceNumber::new(2)).unwrap();
        let src_acct =
            ForwardingQuotaAccount::new(plan.quota().source().owner().clone(), Some(768)).unwrap();
        let dst_acct =
            ForwardingQuotaAccount::new(plan.quota().destination().owner().clone(), Some(512))
                .unwrap();
        let src_one = src_acct
            .admit_source_outbox(plan, &op_id, 256, 300)
            .unwrap();
        let src_two = src_one
            .admit_source_outbox(plan, &op_id_2, 256, 400)
            .unwrap();
        assert_eq!(dst_acct.committed_bytes(), 0);
        assert_eq!(
            dst_acct.admit_source_outbox(plan, &op_id, 256, 300),
            Err(ForwardingQuotaError::WrongSide {
                expected: ForwardingSide::Source,
                found: ForwardingSide::Destination,
            })
        );

        assert_eq!(
            plan.evaluate_source_completion(&op_id, &DestinationDeliveryOutcome::Ambiguous)
                .unwrap(),
            SourceCompletionDecision::RetainPendingForRetry
        );
        assert_eq!(
            plan.evaluate_source_completion(
                &op_id,
                &DestinationDeliveryOutcome::RetryableRefusal(
                    DestinationRetryableRefusal::DestinationQuotaExceeded,
                ),
            )
            .unwrap(),
            SourceCompletionDecision::RetainPendingForRetry
        );

        let (dst_committed, s1, c1) = dst_acct
            .admit_destination_delivery(plan, &op_id, 256, 512)
            .unwrap();
        assert_eq!(s1, DestinationDeliveryStatus::FirstCommit);
        assert_eq!(c1, DestinationQuotaCharge::ChargedOnce { bytes: 512 });
        let (dst_dup, s2, c2) = dst_committed
            .admit_destination_delivery(plan, &op_id, 256, 512)
            .unwrap();
        assert_eq!(s2, DestinationDeliveryStatus::DuplicateAlreadyCommitted);
        assert_eq!(c2, DestinationQuotaCharge::ZeroDuplicate);
        assert_eq!(dst_dup, dst_committed);

        // Stale destination authority in ack refuses; matching destination ack completes op 1
        // without touching op 2's pending 400B obligation.
        let stale_ack = DestinationAcknowledgement::first_commit(
            op_id.clone(),
            stale_dst_auth,
            DestinationCommitProof {
                term: cross_plan.destination_observation().observed_term(),
                commit_index: 1,
                effect: DestinationCommitEffect::QueueEnqueued {
                    sequence: SequenceNumber::new(1),
                },
            },
            512,
        )
        .unwrap();
        assert_eq!(
            plan.verify_destination_acknowledgement(&op_id, &stale_ack),
            Err(ForwardingCompletionError::DestinationAuthorityMismatch)
        );

        let good_ack = DestinationAcknowledgement::duplicate_commit(
            op_id.clone(),
            cross_dst_q.authority().clone(),
            DestinationCommitProof {
                term: cross_plan.destination_observation().observed_term(),
                commit_index: cross_plan.destination_observation().applied_index(),
                effect: DestinationCommitEffect::QueueEnqueued {
                    sequence: SequenceNumber::new(1),
                },
            },
        )
        .unwrap();
        let verified = cross_plan
            .verify_destination_acknowledgement_against_observation(&op_id, &good_ack)
            .unwrap();
        let src_after_op1 = src_two.release_source_outbox(&verified).unwrap();
        assert_eq!(src_after_op1.committed_bytes(), 400);
        assert_eq!(src_after_op1.active_obligations(), 1);
        assert_eq!(
            src_after_op1.release_source_outbox(&verified),
            Err(ForwardingQuotaError::ObligationNotPending {
                sequence: SequenceNumber::new(1),
            })
        );

        // Proof: zero Clock samples and zero Raft log mutations across ALL forwarding reads/plans!
        assert_eq!(source_graph.total_clock_samples(), src_clock_before);
        assert_eq!(dest_graph.total_clock_samples(), dst_clock_before);
        assert_eq!(source_graph.leader_last_index(0), src_last_before);
        assert_eq!(dest_graph.leader_last_index(0), dst_last_before);

        // 6. Reopen BOTH 3-voter Fjall groups in place and prove retained authorities re-validate.
        source_graph.reopen_in_place().await;
        dest_graph.reopen_in_place().await;
        source_graph.elect(0).await;
        dest_graph.elect(0).await;

        let src_reopened = source_graph.router(2);
        let dst_reopened = dest_graph.router(2);
        let src_obs = cross_placement
            .validate_source_authority(
                &src_reopened,
                q_src.authority(),
                ForwardingSourceRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let dst_obs = cross_placement
            .validate_destination_authority(
                &dst_reopened,
                cross_dst_q.authority(),
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        assert!(src_obs.observed_term() >= q_src.observed_term());
        assert!(dst_obs.observed_term() >= cross_dst_q.observed_term());
    })
    .catch_unwind()
    .await;

    source_graph.finish().await;
    dest_graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

#[cfg(feature = "consensus-driver-testkit")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_forwarding_leader_failover_fences_stale_term_and_revalidates_retained_authority() {
    let ns = tenant();
    let mut graph = Graph::new("group-failover", ns.clone(), false).await;

    let result = std::panic::AssertUnwindSafe(async {
        graph.elect(0).await;
        let term1 = graph.replicas[0].driver_status().term;
        assert!(term1 >= 1);

        let router = graph.router(1);
        let src_q = path("src-orders");
        let dst_q = path("dst-orders");
        router
            .propose(
                &ns,
                src_q.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                deadline(),
            )
            .await
            .unwrap();
        router
            .propose(
                &ns,
                dst_q.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                deadline(),
            )
            .await
            .unwrap();

        let same_placement =
            ForwardingClusterPlacement::same_placement(FixedPlacement::from_router(&router));
        let term1_src = same_placement
            .capture_source(
                &router,
                &ns,
                &src_q,
                ForwardingSourceRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let term1_dst = same_placement
            .capture_destination(
                &router,
                &ns,
                &dst_q,
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(term1_src.observed_term(), term1);
        assert_eq!(term1_dst.observed_term(), term1);

        let term1_plan = same_placement
            .plan(
                &term1_src,
                &term1_dst,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            )
            .unwrap();

        let leader1_clock_before = graph.clocks[0].samples();
        let leader1_last_before = graph.replicas[0].driver_status().observed_last;

        // Either follower may have supplied the quorum for the catalog writes.
        // Let both catch up before isolating their current leader.
        graph.wait_for_all_applied(leader1_last_before).await;

        // Isolate old Leader 1 from Voters 2 and 3.
        graph.controls[0].block([2, 3, 0]);
        graph.controls[1].block([1, 0, 0]);
        graph.controls[2].block([1, 0, 0]);

        // Minority old Leader 1 cannot validate retained forwarding authority.
        let minority_validation = same_placement
            .validate_source_authority(
                &router,
                term1_src.authority(),
                ForwardingSourceRole::Queue,
                Instant::now() + Duration::from_millis(350),
            )
            .await;
        assert!(matches!(
            minority_validation,
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::Primary(PrimaryError::Unavailable),
            })
        ));
        assert_eq!(graph.clocks[0].samples(), leader1_clock_before);
        assert_eq!(
            graph.replicas[0].driver_status().observed_last,
            leader1_last_before
        );

        // Expire peer leases on Voters 2 & 3 and elect Voter 2 in term T2 > T1.
        graph.controls[1].block([1, 3, 0]);
        graph.controls[2].block([1, 2, 0]);
        for replica in &graph.replicas[1..] {
            for _ in 0..10 {
                replica.tick().unwrap().wait().await.unwrap();
            }
            wait_for("drained isolated vote traffic", || {
                replica.driver_status().pending_outbound == 0
            })
            .await;
        }
        for follower in &graph.controls[1..] {
            follower.block([1, 0, 0]);
        }
        graph.elect(1).await;
        let term2 = graph.replicas[1].driver_status().term;
        assert!(term2 > term1);
        assert_eq!(graph.replicas[0].driver_status().role, Role::Leader);
        assert_eq!(graph.replicas[0].driver_status().term, term1);

        // 1. Term-T1 forwarding captures and plan MUST fail term verification against T2.
        assert!(matches!(
            term1_src.verify_current_term(term2),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term,
                    current_term,
                },
            }) if observed_term == term1 && current_term == term2
        ));
        assert!(matches!(
            term1_dst.verify_current_term(term2),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Destination,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term,
                    current_term,
                },
            }) if observed_term == term1 && current_term == term2
        ));
        assert!(matches!(
            term1_plan.verify_source_current_term(term2),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term,
                    current_term,
                },
            }) if observed_term == term1 && current_term == term2
        ));
        assert!(matches!(
            term1_plan.verify_destination_current_term(term2),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Destination,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term,
                    current_term,
                },
            }) if observed_term == term1 && current_term == term2
        ));

        // 2. Re-validating retained authorities against new Leader 2 proves term-T2 authority
        // while leaving partitioned old Leader 1 untouched.
        let new_router = graph.router(2);
        let term2_src_obs = same_placement
            .validate_source_authority(
                &new_router,
                term1_src.authority(),
                ForwardingSourceRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let term2_dst_obs = same_placement
            .validate_destination_authority(
                &new_router,
                term1_dst.authority(),
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(term2_src_obs.observed_term(), term2);
        assert_eq!(term2_dst_obs.observed_term(), term2);

        // 3. A term-T2 plan rejects an acknowledgement claiming stale term T1 < T2.
        let term2_src = same_placement
            .capture_source(
                &new_router,
                &ns,
                &src_q,
                ForwardingSourceRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let term2_dst = same_placement
            .capture_destination(
                &new_router,
                &ns,
                &dst_q,
                ForwardingDestinationRole::Queue,
                deadline(),
            )
            .await
            .unwrap();
        let term2_plan = same_placement
            .plan(
                &term2_src,
                &term2_dst,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                deadline(),
            )
            .unwrap();
        let op_id = term2_plan
            .plan()
            .operation_id(SequenceNumber::new(1))
            .unwrap();
        let stale_term_ack = DestinationAcknowledgement::duplicate_commit(
            op_id.clone(),
            term2_dst.authority().clone(),
            DestinationCommitProof {
                term: term1,
                commit_index: 1,
                effect: DestinationCommitEffect::QueueEnqueued {
                    sequence: SequenceNumber::new(1),
                },
            },
        )
        .unwrap();
        assert!(matches!(
            term2_plan.verify_destination_acknowledgement_against_observation(
                &op_id,
                &stale_term_ack,
            ),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Destination,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term,
                    current_term,
                },
            }) if observed_term == term2 && current_term == term1
        ));

        assert_eq!(graph.clocks[0].samples(), leader1_clock_before);
        assert_eq!(
            graph.replicas[0].driver_status().observed_last,
            leader1_last_before
        );
    })
    .catch_unwind()
    .await;

    graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}
