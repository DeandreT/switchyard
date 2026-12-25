//! Three distinct retained Fjall owners use the real Raft core and peer TCP
//! path. This graph exercises the in-process primary API, not server consumers.

#![recursion_limit = "256"]

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use cluster::consensus::{
    ConsensusError, ConsensusIdentity, Voter,
    driver::{
        DriverError, DriverOptions, Role,
        application::{ApplicationError, ApplicationLimits, ApplicationResult},
        primary::{
            PrimaryClock, PrimaryError, PrimaryOwner, PrimaryReplica, PrimaryRouter, ReadQuery,
            ReadResult, ReadValue,
        },
    },
};
use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, EntityBinding, EntityPath,
    IndexedApplyOutcome, NamespaceName, SequenceNumber, StateMachine, Timestamp,
};
use futures_util::FutureExt;
use storage::{ConsensusFjallStore, MemoryStore, StateStore, WriteBatch};
use tokio::{
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

#[cfg(feature = "consensus-driver-testkit")]
#[path = "consensus_primary/faults.rs"]
mod faults;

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

fn create() -> CommandKind {
    CommandKind::CreateQueue {
        config: Default::default(),
    }
}

fn send(id: &str) -> CommandKind {
    CommandKind::Send {
        message_id: id.into(),
        body: b"fixture".to_vec(),
        time_to_live_millis: None,
        session_id: None,
        scheduled_enqueue_at: None,
        envelope: None,
    }
}

fn ready() -> ReadQuery {
    ReadQuery::ReadySequences {
        entity: queue(),
        limit: 8,
    }
}

fn assert_ready(result: ReadResult, sequences: &[u64]) {
    assert!(result.read_index > 0 && result.applied_index >= result.read_index);
    assert_eq!(
        result.value,
        ReadValue::ReadySequences(sequences.iter().copied().map(SequenceNumber::new).collect())
    );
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

    #[cfg(feature = "consensus-driver-testkit")]
    fn set(&self, now: u64) {
        self.now.store(now, Ordering::SeqCst);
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
    #[cfg(feature = "consensus-driver-testkit")]
    persist_gate: Arc<faults::PersistGate>,
}

impl Graph {
    async fn new(automatic: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let sockets: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let placement = ConsensusIdentity::new(
            "primary-fixture".into(),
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
        #[cfg(feature = "consensus-driver-testkit")]
        let persist_gate = Arc::new(faults::PersistGate::default());
        for (i, clock) in clocks.iter().enumerate() {
            let (owner, replica) = PrimaryOwner::bind(
                placement.clone(),
                i as u64 + 1,
                options.clone(),
                limits,
                clock.primary(),
                true,
                || {
                    let store =
                        ConsensusFjallStore::open(directory.path().join(format!("store-{i}")))?;
                    #[cfg(feature = "consensus-driver-testkit")]
                    let store =
                        faults::GatedStore::new(store, (i == 0).then(|| persist_gate.clone()));
                    Ok(store)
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
            directory,
            placement,
            replicas: replicas.try_into().ok().unwrap(),
            clocks,
            owners,
            #[cfg(feature = "consensus-driver-testkit")]
            controls: controls.try_into().ok().unwrap(),
            #[cfg(feature = "consensus-driver-testkit")]
            persist_gate,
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

    async fn write(&self, router: &PrimaryRouter, kind: CommandKind) -> ApplicationResult {
        router
            .propose(&namespace(), queue(), kind, deadline())
            .await
            .unwrap()
    }

    async fn finish(&mut self) {
        for replica in &self.replicas {
            replica.retire();
        }
        for running in self.owners.drain(..) {
            let owner = timeout(WAIT, running).await.unwrap().unwrap();
            assert!(owner.error().is_none(), "owner failed: {:?}", owner.error());
        }
    }
}

// Capture a valid retained authority from a controlled generation mismatch.
// No replicated owner/store is edited: the graph must refuse this unchanged
// token rather than recapture its live generation at the forwarded target.
fn stale_binding() -> EntityBinding {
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
            create(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_placement_and_follower_ingress_use_elected_owner_and_retained_binding() {
    let mut graph = Graph::new(true).await;
    let result = std::panic::AssertUnwindSafe(async {
        let router = graph.router(3);
        let renamed = ConsensusIdentity::new(
            graph.placement.cluster().into(), "renamed".into(), namespace(), graph.placement.voters().clone(),
        ).unwrap();
        let mut remapped = graph.placement.voters().clone();
        remapped[0].id = 4;
        let changed_voters = ConsensusIdentity::new(
            graph.placement.cluster().into(), graph.placement.group().into(), namespace(), remapped,
        ).unwrap();
        for other in [renamed, changed_voters] {
            assert!(matches!(
                PrimaryRouter::new(other, graph.replicas.clone(), 3), Err(PrimaryError::PlacementMismatch)
            ));
        }
        let mut duplicate = graph.replicas.clone();
        duplicate[2] = duplicate[1].clone();
        assert!(matches!(
            PrimaryRouter::new(graph.placement.clone(), duplicate, 3), Err(PrimaryError::PlacementMismatch)
        ));
        assert!(matches!(
            router.propose(&NamespaceName::new("foreign").unwrap(), queue(), create(), deadline()).await,
            Err(PrimaryError::WrongNamespace)
        ));
        assert!(matches!(
            router.read(&namespace(), ready(), deadline()).await, Err(PrimaryError::Unavailable)
        ));
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [0; 3]);

        graph.elect(1).await;
        let created = graph.write(&router, create()).await;
        assert!(matches!(created.outcome, IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)));
        let retained = router.read(&namespace(), ReadQuery::BindEntity(queue()), deadline()).await.unwrap();
        assert_eq!(retained.term, created.term);
        assert!(retained.read_index >= created.raft_index);
        let ReadValue::Binding(binding) = retained.value else {
            panic!("binding read");
        };
        assert_eq!(binding.generation(), 1);
        assert!(matches!(
            router.propose_bound(stale_binding(), send("stale"), deadline()).await.unwrap().outcome,
            IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding)
        ));
        assert!(matches!(
            router.propose_bound(binding, send("live"), deadline()).await.unwrap().outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) if sequence == SequenceNumber::new(1)
        ));
        assert_ready(router.read(&namespace(), ready(), deadline()).await.unwrap(), &[1]);
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [0, 3, 0]);
    }).catch_unwind().await;
    graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }

    let mut remapped = graph.placement.voters().clone();
    remapped[0].id = 4;
    let incompatible = ConsensusIdentity::new(
        graph.placement.cluster().into(),
        graph.placement.group().into(),
        namespace(),
        remapped,
    )
    .unwrap();
    let reopened = PrimaryOwner::bind(
        incompatible,
        2,
        DriverOptions::default(),
        ApplicationLimits::default(),
        graph.clocks[1].primary(),
        false,
        || ConsensusFjallStore::open(graph.directory.path().join("store-1")),
    )
    .await;
    assert!(matches!(
        reopened,
        Err(DriverError::Application(ApplicationError::Consensus(
            ConsensusError::ForeignIdentity
        )))
    ));
}
