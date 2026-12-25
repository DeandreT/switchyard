//! Fixed-group transaction placement, quorum authority capture, inherited
//! topic/subscription placement, reopen custody, leader-change term fencing,
//! and independent frozen fingerprint / binding byte verification over three
//! distinct Fjall stores and real peer TCP.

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
    Journal,
    consensus::{
        ConsensusError, ConsensusIdentity, FixedPlacement, PlacementBoundIntent,
        PlacementResolutionError, Voter,
        driver::{
            DriverError, DriverOptions, Role,
            application::{ApplicationError, ApplicationLimits},
            primary::{PrimaryClock, PrimaryError, PrimaryOwner, PrimaryReplica, PrimaryRouter},
        },
    },
};
use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, DurableProposal,
    DurableProposalAuthority, EntityBinding, EntityBindingKind, EntityPath, IndexedApplyOutcome,
    NamespaceName, ReceiveMode, SequenceNumber, StateMachine, SubscriptionConfig, SubscriptionName,
    Timestamp, TopicConfig, TransactionPlacement, TransactionPlacementError, TransactionTargetRole,
};
use futures_util::FutureExt;
use sha2::{Digest, Sha256};
use storage::{ConsensusBackend, ConsensusFjallStore, MemoryStore, StateStore, WriteBatch};
use tokio::{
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

fn topic() -> EntityPath {
    EntityPath::new("events").unwrap()
}

fn sub_name() -> SubscriptionName {
    SubscriptionName::new("audit").unwrap()
}

fn session_sub_name() -> SubscriptionName {
    SubscriptionName::new("grouped").unwrap()
}

fn send(id: &str) -> CommandKind {
    CommandKind::Send {
        message_id: id.into(),
        body: b"placement-fixture".to_vec(),
        time_to_live_millis: None,
        session_id: None,
        scheduled_enqueue_at: None,
        envelope: None,
    }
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

struct Graph {
    directory: tempfile::TempDir,
    placement: ConsensusIdentity,
    replicas: [PrimaryReplica; 3],
    clocks: [Clock; 3],
    owners: Vec<JoinHandle<PrimaryOwner>>,
    #[cfg(feature = "consensus-driver-testkit")]
    controls: [cluster::consensus::driver::testing::NetworkControl; 3],
}

impl Graph {
    async fn new(automatic: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let sockets: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let placement = ConsensusIdentity::new(
            "placement-fixture".into(),
            "group-one".into(),
            namespace(),
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: sockets[i].local_addr().unwrap(),
            }),
        )
        .unwrap();
        drop(sockets);
        let clocks = [Clock::new(1000), Clock::new(2000), Clock::new(9000)];
        let options = DriverOptions {
            tick_interval: automatic.then_some(Duration::from_millis(30)),
            election_ticks: if automatic { 300 } else { 10 },
            ..Default::default()
        };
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
            let (owner, replica) = PrimaryOwner::bind(
                placement.clone(),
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
            directory,
            placement,
            replicas: replicas.try_into().ok().unwrap(),
            clocks,
            owners,
            #[cfg(feature = "consensus-driver-testkit")]
            controls: controls.try_into().ok().unwrap(),
        }
    }

    fn router(&self, ingress: u64) -> PrimaryRouter {
        PrimaryRouter::new(self.placement.clone(), self.replicas.clone(), ingress).unwrap()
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
}

/// Seed a stale generation-2 queue binding from an isolated task-owned local
/// store without editing any replicated store or implying replicated retirement.
fn stale_local_queue_binding() -> EntityBinding {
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
                config: Default::default(),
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

fn independent_fingerprint(
    cluster: &str,
    group: &str,
    namespace: &str,
    sorted_voters: &[(u64, &str)],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"switchyard fixed consensus identity v1\0");
    for field in [cluster, group, namespace] {
        hash.update((field.len() as u32).to_be_bytes());
        hash.update(field.as_bytes());
    }
    for (id, endpoint) in sorted_voters {
        hash.update(id.to_be_bytes());
        hash.update((endpoint.len() as u32).to_be_bytes());
        hash.update(endpoint.as_bytes());
    }
    hash.finalize().into()
}

#[test]
fn fixed_placement_ingress_and_frozen_fingerprint_and_binding_bytes() {
    let ns = namespace();
    let v1: SocketAddr = "127.0.0.1:19001".parse().unwrap();
    let v2: SocketAddr = "127.0.0.1:19002".parse().unwrap();
    let v3: SocketAddr = "127.0.0.1:19003".parse().unwrap();

    // Unsorted voter input canonicalizes to the exact same fingerprint.
    let identity = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-one".into(),
        ns.clone(),
        [
            Voter {
                id: 3,
                endpoint: v3,
            },
            Voter {
                id: 1,
                endpoint: v1,
            },
            Voter {
                id: 2,
                endpoint: v2,
            },
        ],
    )
    .unwrap();
    let expected_fp = independent_fingerprint(
        "cluster-a",
        "group-one",
        "tenant",
        &[
            (1, "127.0.0.1:19001"),
            (2, "127.0.0.1:19002"),
            (3, "127.0.0.1:19003"),
        ],
    );
    let fixed = FixedPlacement::resolve_ingress(&ns, Some(&identity)).unwrap();
    assert_eq!(fixed.fingerprint(), &expected_fp);
    assert_eq!(
        fixed.transaction_placement(),
        &TransactionPlacement::new(ns.clone(), expected_fp)
    );

    // Missing placement or foreign namespace refuses before any read/mutation.
    assert!(matches!(
        FixedPlacement::resolve_ingress(&ns, None),
        Err(PlacementResolutionError::MissingPlacement)
    ));
    let foreign_ns = NamespaceName::new("foreign").unwrap();
    assert!(matches!(
        FixedPlacement::resolve_ingress(&foreign_ns, Some(&identity)),
        Err(PlacementResolutionError::WrongNamespace)
    ));

    // Distinct cluster/group, distinct voters, and distinct namespace each classify distinctly.
    let other_group = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-two".into(),
        ns.clone(),
        identity.voters().clone(),
    )
    .unwrap();
    assert!(matches!(
        fixed.verify_identity(&other_group),
        Err(PlacementResolutionError::GroupMismatch)
    ));
    assert_ne!(fixed.fingerprint(), &other_group.fingerprint());

    let mut changed_voters = identity.voters().clone();
    changed_voters[2].id = 9;
    let voter_id_mismatch = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-one".into(),
        ns.clone(),
        changed_voters,
    )
    .unwrap();
    assert!(matches!(
        fixed.verify_identity(&voter_id_mismatch),
        Err(PlacementResolutionError::VoterMismatch)
    ));

    let mut changed_endpoint = identity.voters().clone();
    changed_endpoint[1].endpoint = "127.0.0.1:19999".parse().unwrap();
    let endpoint_mismatch = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-one".into(),
        ns.clone(),
        changed_endpoint,
    )
    .unwrap();
    assert!(matches!(
        fixed.verify_identity(&endpoint_mismatch),
        Err(PlacementResolutionError::VoterMismatch)
    ));

    let foreign_identity = ConsensusIdentity::new(
        "cluster-a".into(),
        "group-one".into(),
        foreign_ns,
        identity.voters().clone(),
    )
    .unwrap();
    assert!(matches!(
        fixed.verify_identity(&foreign_identity),
        Err(PlacementResolutionError::WrongNamespace)
    ));

    // PlacementBoundIntent enforces non-empty, same-placement, non-shadow, and deadline shortening only.
    let local = StateMachine::new(MemoryStore::default());
    local
        .apply(&Command::new(
            ns.clone(),
            queue(),
            Timestamp::UNIX_EPOCH,
            CommandKind::CreateQueue {
                config: Default::default(),
            },
        ))
        .unwrap();
    let live_binding = local.bind_entity(&ns, &queue()).unwrap();
    let shadow_binding = local
        .bind_entity(&ns, &queue().dead_letter_queue().unwrap())
        .unwrap();
    let live_auth = fixed
        .transaction_placement()
        .bind_authority(live_binding.clone())
        .unwrap();
    let shadow_auth = fixed
        .transaction_placement()
        .bind_authority(shadow_binding)
        .unwrap();
    let other_group_auth = FixedPlacement::from_identity(other_group)
        .transaction_placement()
        .bind_authority(live_binding)
        .unwrap();

    let now = Instant::now();
    let original_deadline = now + Duration::from_secs(5);
    assert!(matches!(
        PlacementBoundIntent::new(
            fixed.transaction_placement().clone(),
            vec![],
            original_deadline,
        ),
        Err(PlacementResolutionError::EmptyIntent)
    ));
    assert!(matches!(
        PlacementBoundIntent::new(
            fixed.transaction_placement().clone(),
            vec![live_auth.clone(), other_group_auth],
            original_deadline,
        ),
        Err(PlacementResolutionError::PlacementMismatch)
    ));
    assert!(matches!(
        PlacementBoundIntent::new(
            fixed.transaction_placement().clone(),
            vec![shadow_auth],
            original_deadline,
        ),
        Err(PlacementResolutionError::Authority(
            TransactionPlacementError::ShadowAlias
        ))
    ));
    let intent = PlacementBoundIntent::new(
        fixed.transaction_placement().clone(),
        vec![live_auth],
        original_deadline,
    )
    .unwrap();
    // Forwarding can only tighten the deadline, never extend it.
    let tightened = intent
        .clone()
        .shorten_deadline(now + Duration::from_secs(2));
    assert_eq!(tightened.deadline(), now + Duration::from_secs(2));
    let not_extended = intent.shorten_deadline(now + Duration::from_secs(30));
    assert_eq!(not_extended.deadline(), original_deadline);

    // Definite non-admission vs Unknown classification.
    assert!(
        PlacementResolutionError::Primary(PrimaryError::Unavailable).is_definite_non_admission()
    );
    assert!(PlacementResolutionError::WrongNamespace.is_definite_non_admission());
    assert!(!PlacementResolutionError::Primary(PrimaryError::Unknown).is_definite_non_admission());
    assert!(
        PlacementResolutionError::Primary(PrimaryError::Read(BrokerError::TopicTopologyCorrupt))
            .is_infrastructure_fault()
    );
    assert!(
        !PlacementResolutionError::Primary(PrimaryError::Read(BrokerError::EntityNotFound))
            .is_infrastructure_fault()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_routing_inheritance_reopen_and_cross_group_refusals() {
    let mut graph = Graph::new(true).await;
    let ns = namespace();
    let q = queue();
    let t = topic();
    let audit = sub_name();
    let audit_path = t.subscription(&audit).unwrap();
    let grouped = session_sub_name();

    let (
        initial_queue_binding,
        initial_topic_binding,
        initial_sub_binding,
        completed,
        expected_frozen_bound_bytes,
    ) = {
        let result = std::panic::AssertUnwindSafe(async {
            // Follower ingress: voter 3 routes to elected leader voter 2.
            let router = graph.router(3);
            let fixed = FixedPlacement::resolve_ingress(&ns, Some(router.placement())).unwrap();
            assert_eq!(fixed, FixedPlacement::from_router(&router));
            assert_eq!(fixed.identity(), &graph.placement);

            graph.elect(1).await;

            // Create queue, topic, ordinary subscription, and session subscription via follower ingress.
            assert!(matches!(
                router
                    .propose(
                        &ns,
                        q.clone(),
                        CommandKind::CreateQueue {
                            config: Default::default()
                        },
                        deadline()
                    )
                    .await
                    .unwrap()
                    .outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
            ));
            assert!(matches!(
                router
                    .propose(
                        &ns,
                        t.clone(),
                        CommandKind::CreateTopic {
                            config: TopicConfig::default()
                        },
                        deadline()
                    )
                    .await
                    .unwrap()
                    .outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::TopicCreated)
            ));
            assert!(matches!(
                router
                    .propose(
                        &ns,
                        t.clone(),
                        CommandKind::CreateSubscription {
                            name: audit.clone(),
                            config: SubscriptionConfig {
                                dead_lettering_on_filter_evaluation_exceptions: false,
                                ..SubscriptionConfig::default()
                            },
                        },
                        deadline()
                    )
                    .await
                    .unwrap()
                    .outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::SubscriptionCreated { .. })
            ));
            assert!(matches!(
                router
                    .propose(
                        &ns,
                        t.clone(),
                        CommandKind::CreateSubscription {
                            name: grouped.clone(),
                            config: SubscriptionConfig {
                                requires_session: true,
                                ..SubscriptionConfig::default()
                            },
                        },
                        deadline()
                    )
                    .await
                    .unwrap()
                    .outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::SubscriptionCreated { .. })
            ));

            // Capture queue, topic, and inherited subscription placement through follower ingress.
            let q_cap = fixed
                .capture_authority(
                    &router,
                    &ns,
                    &q,
                    TransactionTargetRole::QueueSend,
                    deadline(),
                )
                .await
                .unwrap();
            assert_eq!(q_cap.binding().generation(), 1);
            assert_eq!(q_cap.binding().kind(), EntityBindingKind::Queue);
            assert_eq!(q_cap.placement(), fixed.transaction_placement());

            let inherited = fixed
                .capture_inherited_subscription(&router, &ns, &t, &audit, deadline())
                .await
                .unwrap();
            assert_eq!(inherited.placement(), fixed.transaction_placement());
            assert_eq!(inherited.parent().binding().generation(), 1);
            assert_eq!(inherited.subscription().binding().generation(), 1);
            assert_eq!(
                inherited.dead_letter_shadow(),
                &audit_path.dead_letter_queue().unwrap()
            );
            assert!(
                !inherited
                    .config()
                    .dead_lettering_on_filter_evaluation_exceptions
            );

            // Session subscription refuses cleanly as UnsupportedProfile via follower ingress.
            let err = fixed
                .capture_inherited_subscription(&router, &ns, &t, &grouped, deadline())
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                PlacementResolutionError::Authority(TransactionPlacementError::UnsupportedProfile)
            ));
            assert!(!err.is_infrastructure_fault());

            // Pre-routing refusals (wrong namespace, other group with equal gen=1, mismatched
            // voters, shadow alias, wrong kind, expired deadline) sample zero clocks!
            let samples_before = graph.clocks.each_ref().map(Clock::samples);
            let foreign_ns = NamespaceName::new("foreign").unwrap();
            assert!(matches!(
                fixed
                    .capture_authority(
                        &router,
                        &foreign_ns,
                        &q,
                        TransactionTargetRole::QueueSend,
                        deadline(),
                    )
                    .await,
                Err(PlacementResolutionError::WrongNamespace)
            ));
            assert!(matches!(
                fixed
                    .capture_authority(
                        &router,
                        &ns,
                        &q.dead_letter_queue().unwrap(),
                        TransactionTargetRole::QueueSettle,
                        deadline(),
                    )
                    .await,
                Err(PlacementResolutionError::Authority(
                    TransactionPlacementError::ShadowAlias
                ))
            ));
            assert!(matches!(
                fixed
                    .capture_authority(
                        &router,
                        &ns,
                        &q,
                        TransactionTargetRole::TopicPublish,
                        deadline(),
                    )
                    .await,
                Err(PlacementResolutionError::Authority(
                    TransactionPlacementError::WrongEntityKind {
                        expected: EntityBindingKind::Topic,
                        found: EntityBindingKind::Queue,
                    }
                ))
            ));

            // Other group with SAME namespace and EQUAL local generation (1).
            let other_group_id = ConsensusIdentity::new(
                graph.placement.cluster().into(),
                "group-two".into(),
                ns.clone(),
                graph.placement.voters().clone(),
            )
            .unwrap();
            let other_group = FixedPlacement::from_identity(other_group_id);
            let other_group_auth = other_group
                .transaction_placement()
                .bind_authority(q_cap.binding().clone())
                .unwrap();
            assert!(matches!(
                fixed
                    .propose_with_authority(
                        &router,
                        &other_group_auth,
                        send("cross-group"),
                        deadline()
                    )
                    .await,
                Err(PlacementResolutionError::PlacementMismatch)
            ));
            assert!(matches!(
                other_group
                    .propose_with_authority(
                        &router,
                        &other_group_auth,
                        send("wrong-router"),
                        deadline()
                    )
                    .await,
                Err(PlacementResolutionError::GroupMismatch)
            ));

            // Mismatched voter identity on FixedPlacement refuses before touching router.
            let mut remapped = graph.placement.voters().clone();
            remapped[0].id = 77;
            let mismatched_voter = FixedPlacement::from_identity(
                ConsensusIdentity::new(
                    graph.placement.cluster().into(),
                    graph.placement.group().into(),
                    ns.clone(),
                    remapped,
                )
                .unwrap(),
            );
            assert!(matches!(
                mismatched_voter
                    .capture_authority(
                        &router,
                        &ns,
                        &q,
                        TransactionTargetRole::QueueSend,
                        deadline()
                    )
                    .await,
                Err(PlacementResolutionError::VoterMismatch)
            ));

            // Expired deadline refuses as definite non-admission before admission.
            let expired_err = fixed
                .propose_with_authority(
                    &router,
                    q_cap.authority(),
                    send("expired"),
                    Instant::now() - Duration::from_millis(1),
                )
                .await
                .unwrap_err();
            assert!(matches!(
                expired_err,
                PlacementResolutionError::Primary(PrimaryError::Unavailable)
            ));
            assert!(expired_err.is_definite_non_admission());
            assert_eq!(graph.clocks.each_ref().map(Clock::samples), samples_before);

            // Stale binding (gen 2 from task-owned local fixture) is carried unchanged and
            // refused at replicated apply without mutating live queue state.
            let stale_auth = fixed
                .transaction_placement()
                .bind_authority(stale_local_queue_binding())
                .unwrap();
            let stale_applied = fixed
                .propose_with_authority(&router, &stale_auth, send("stale"), deadline())
                .await
                .unwrap();
            assert!(matches!(
                stale_applied.outcome,
                IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding)
            ));

            // Valid retained authority sends and settles cleanly through follower ingress.
            let sent = fixed
                .propose_with_authority(&router, q_cap.authority(), send("live-1"), deadline())
                .await
                .unwrap();
            assert!(matches!(
                sent.outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence })
                    if sequence == SequenceNumber::new(1)
            ));
            let received = fixed
                .propose_with_authority(
                    &router,
                    q_cap.authority(),
                    CommandKind::Receive {
                        mode: ReceiveMode::PeekLock,
                        lock_duration_millis: None,
                        session: None,
                    },
                    deadline(),
                )
                .await
                .unwrap();
            let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) =
                received.outcome
            else {
                panic!("expected peek-lock delivery");
            };
            let lock_token = delivery.lock.expect("lock").token;
            let complete_kind = CommandKind::Complete {
                sequence: delivery.sequence,
                lock_token,
            };
            // Leave voter 1 at Receive across shutdown. Voters 2 and 3 can
            // still commit the single completion through follower ingress.
            #[cfg(feature = "consensus-driver-testkit")]
            {
                wait_for("voter 1 applied Receive", || {
                    graph.replicas[0].status().applied_ordinal == received.application_ordinal
                })
                .await;
                graph.controls[1].block([1, 0, 0]);
            }
            let completed = fixed
                .propose_with_authority(
                    &router,
                    q_cap.authority(),
                    complete_kind.clone(),
                    deadline(),
                )
                .await
                .unwrap();
            assert!(matches!(
                completed.outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::Completed)
            ));
            q_cap.verify_applied_result(&completed).unwrap();

            // Independently compute expected frozen SWDP V1 bound bytes for that completion
            // (leader voter 2's clock is pinned at 2000ms).
            let expected_frozen = DurableProposal::bound(BoundCommand::new(
                q_cap.binding().clone(),
                Command::new(
                    ns.clone(),
                    q.clone(),
                    Timestamp::from_millis(2000),
                    complete_kind,
                ),
            ))
            .unwrap()
            .encode()
            .unwrap();

            (
                q_cap.binding().clone(),
                inherited.parent().binding().clone(),
                inherited.subscription().binding().clone(),
                completed,
                expected_frozen,
            )
        })
        .catch_unwind()
        .await;
        match result {
            Ok(values) => values,
            Err(payload) => {
                graph.finish().await;
                std::panic::resume_unwind(payload);
            }
        }
    };

    // Reopen all three original ClosedPrimaryOwners (preserving replica custody)
    // and verify identity, bindings, and topic-to-subscription inheritance match.
    graph.reopen_in_place().await;
    let reopen_result = std::panic::AssertUnwindSafe(async {
        let router = graph.router(1);
        let fixed = FixedPlacement::resolve_ingress(&ns, Some(router.placement())).unwrap();
        assert_eq!(fixed.identity(), &graph.placement);
        #[cfg(feature = "consensus-driver-testkit")]
        graph.controls[2].block([1, 0, 0]);
        graph.elect(2).await;

        let reopened_q = fixed
            .capture_authority(
                &router,
                &ns,
                &q,
                TransactionTargetRole::QueueSend,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(reopened_q.binding(), &initial_queue_binding);

        let reopened_inherited = fixed
            .capture_inherited_subscription(&router, &ns, &t, &audit, deadline())
            .await
            .unwrap();
        assert_eq!(
            reopened_inherited.parent().binding(),
            &initial_topic_binding
        );
        assert_eq!(
            reopened_inherited.subscription().binding(),
            &initial_sub_binding
        );
        assert_eq!(
            reopened_inherited.placement(),
            fixed.transaction_placement()
        );

        // Quorum reads can succeed while a reopened follower is still behind.
        // Election blanks advance Raft, but do not consume an F0 ordinal.
        let all_applied = || {
            graph.replicas.iter().all(|replica| {
                let status = replica.status();
                status.committed_raft >= completed.raft_index
                    && status.applied_raft >= completed.raft_index
                    && status.projected_commit >= completed.application_ordinal
                    && status.applied_ordinal >= completed.application_ordinal
            })
        };
        #[cfg(feature = "consensus-driver-testkit")]
        {
            assert!(graph.replicas[0].driver_status().observed_commit < completed.raft_index);
            assert!(!all_applied());
            graph.controls[2].block([0; 3]);
        }
        wait_for("all reopened voters applied Complete", all_applied).await;
    })
    .catch_unwind()
    .await;
    graph.finish().await;
    if let Err(payload) = reopen_result {
        std::panic::resume_unwind(payload);
    }

    // Verify committed F0 journal contains the exact frozen bound proposal bytes on all 3 stores.
    for slot in 0..3 {
        let store = ConsensusFjallStore::open(graph.directory.path().join(format!("store-{slot}")))
            .unwrap();
        let rows = store.scan_from(&[0xf0], &[0xf0], 64).unwrap();
        assert!(rows.len() < 64);
        let mirror = MemoryStore::default();
        let mut batch = WriteBatch::default();
        for (key, value) in rows {
            batch.push_put(key, value);
        }
        mirror.apply(batch).unwrap();
        let entries = Journal::open(mirror)
            .unwrap()
            .read_committed(1, 64)
            .unwrap();
        let last = entries.last().expect("committed proposals");
        assert_eq!(last.index(), completed.application_ordinal, "store-{slot}");
        assert_eq!(
            last.payload(),
            expected_frozen_bound_bytes.as_slice(),
            "store-{slot}"
        );
        let decoded = DurableProposal::decode(last.payload()).unwrap();
        assert_eq!(
            decoded.authority(),
            DurableProposalAuthority::Bound(&initial_queue_binding)
        );
    }

    // Fresh bootstrap on an existing populated store refuses before adoption.
    let rebootstrap = PrimaryOwner::bind(
        graph.placement.clone(),
        1,
        DriverOptions::default(),
        ApplicationLimits::default(),
        graph.clocks[0].primary(),
        true,
        || ConsensusFjallStore::open(graph.directory.path().join("store-0")),
    )
    .await;
    assert!(matches!(
        rebootstrap,
        Err(DriverError::Application(ApplicationError::Corrupt(_)))
    ));

    // Reopen with changed group or voter identity refuses with ConsensusError::ForeignIdentity.
    let foreign_group = ConsensusIdentity::new(
        graph.placement.cluster().into(),
        "renamed-group".into(),
        ns.clone(),
        graph.placement.voters().clone(),
    )
    .unwrap();
    let foreign_reopen = PrimaryOwner::bind(
        foreign_group,
        1,
        DriverOptions::default(),
        ApplicationLimits::default(),
        graph.clocks[0].primary(),
        false,
        || ConsensusFjallStore::open(graph.directory.path().join("store-0")),
    )
    .await;
    assert!(matches!(
        foreign_reopen,
        Err(DriverError::Application(ApplicationError::Consensus(
            ConsensusError::ForeignIdentity
        )))
    ));
}

#[cfg(feature = "consensus-driver-testkit")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leader_change_fences_stale_quorum_capture_without_invalidating_incarnation() {
    let mut graph = Graph::new(false).await;
    let ns = namespace();
    let q = queue();
    let t = topic();
    let audit = sub_name();

    let result = std::panic::AssertUnwindSafe(async {
        let router = graph.router(3);
        let fixed = FixedPlacement::from_router(&router);
        graph.elect(0).await;

        assert!(matches!(
            router
                .propose(
                    &ns,
                    q.clone(),
                    CommandKind::CreateQueue {
                        config: Default::default()
                    },
                    deadline()
                )
                .await
                .unwrap()
                .outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        ));
        assert!(matches!(
            router
                .propose(
                    &ns,
                    t.clone(),
                    CommandKind::CreateTopic {
                        config: TopicConfig::default()
                    },
                    deadline()
                )
                .await
                .unwrap()
                .outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::TopicCreated)
        ));
        assert!(matches!(
            router
                .propose(
                    &ns,
                    t.clone(),
                    CommandKind::CreateSubscription {
                        name: audit.clone(),
                        config: SubscriptionConfig::default()
                    },
                    deadline()
                )
                .await
                .unwrap()
                .outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::SubscriptionCreated { .. })
        ));

        // Capture quorum authority under Leader 1 in term T1.
        let term1_queue = fixed
            .capture_authority(
                &router,
                &ns,
                &q,
                TransactionTargetRole::QueueSend,
                deadline(),
            )
            .await
            .unwrap();
        let term1_sub = fixed
            .capture_inherited_subscription(&router, &ns, &t, &audit, deadline())
            .await
            .unwrap();
        let term1 = term1_queue.observed_term();
        assert_eq!(term1_sub.parent().observed_term(), term1);
        assert_eq!(term1_sub.subscription().observed_term(), term1);
        term1_queue.verify_current_term(term1).unwrap();
        term1_sub.verify_current_term(term1).unwrap();

        let frozen_before_failover = DurableProposal::bound(BoundCommand::new(
            term1_queue.binding().clone(),
            Command::new(ns.clone(), q.clone(), Timestamp::UNIX_EPOCH, send("frozen")),
        ))
        .unwrap()
        .encode()
        .unwrap();

        // Partition old Leader 1 away from Voters 2 & 3. While old Leader 1 is
        // still the only node claiming Leader (in term T1), it cannot reuse T1
        // authority to serve a fresh capture or commit a retained-authority write.
        let leader1_samples_before = graph.clocks[0].samples();
        let leader1_last_before = graph.replicas[0].driver_status().observed_last;
        graph.controls[0].block([2, 3, 0]);
        let minority_deadline = Instant::now() + Duration::from_millis(350);
        let minority_read = fixed
            .capture_authority(
                &router,
                &ns,
                &q,
                TransactionTargetRole::QueueSend,
                minority_deadline,
            )
            .await;
        assert!(matches!(
            minority_read,
            Err(PlacementResolutionError::Primary(PrimaryError::Unavailable))
        ));
        let minority_write = fixed
            .propose_with_authority(
                &router,
                term1_queue.authority(),
                send("minority-old-leader"),
                Instant::now() + Duration::from_millis(350),
            )
            .await;
        assert!(matches!(
            minority_write,
            Err(PlacementResolutionError::Primary(PrimaryError::Unavailable))
        ));
        assert_eq!(graph.clocks[0].samples(), leader1_samples_before);
        assert_eq!(
            graph.replicas[0].driver_status().observed_last,
            leader1_last_before
        );

        // Now expire peer leases on Voters 2 & 3 and elect Voter 2 in term T2 > T1.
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
        // Old Leader 1 still locally believes it is Leader in T1.
        assert_eq!(graph.replicas[0].driver_status().role, Role::Leader);
        assert_eq!(graph.replicas[0].driver_status().term, term1);

        // 1. Stale quorum captures from T1 MUST fail current-term verification against T2.
        assert!(matches!(
            term1_queue.verify_current_term(term2),
            Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term,
                current_term,
            }) if observed_term == term1 && current_term == term2
        ));
        assert!(matches!(
            term1_sub.verify_current_term(term2),
            Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term,
                current_term,
            }) if observed_term == term1 && current_term == term2
        ));

        // 2. Routing with the retained EntityBinding succeeds on new Leader 2 only
        // after Leader 2 proves fresh term-T2 authority; old Leader 1 stays untouched.
        let leader1_ingress = graph.router(1);
        let applied = fixed
            .propose_with_authority(
                &leader1_ingress,
                term1_queue.authority(),
                send("after-failover"),
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(applied.term, term2);
        assert!(matches!(
            applied.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence })
                if sequence == SequenceNumber::new(1)
        ));
        term1_queue.verify_applied_result(&applied).unwrap();
        assert_eq!(graph.clocks[0].samples(), leader1_samples_before);
        assert_eq!(
            graph.replicas[0].driver_status().observed_last,
            leader1_last_before
        );

        // 3. Fresh quorum capture under Leader 2 returns the identical EntityBinding and frozen
        // bytes in term T2 > T1.
        let term2_queue = fixed
            .capture_authority(
                &router,
                &ns,
                &q,
                TransactionTargetRole::QueueSend,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(term2_queue.observed_term(), term2);
        assert_eq!(term2_queue.authority(), term1_queue.authority());
        let frozen_after_failover = DurableProposal::bound(BoundCommand::new(
            term2_queue.binding().clone(),
            Command::new(ns.clone(), q.clone(), Timestamp::UNIX_EPOCH, send("frozen")),
        ))
        .unwrap()
        .encode()
        .unwrap();
        assert_eq!(frozen_after_failover, frozen_before_failover);
    })
    .catch_unwind()
    .await;
    graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}
