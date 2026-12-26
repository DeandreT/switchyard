//! End-to-end verification of issue #588:
//! - bound AMQP ingress over replicated loopback forwarding: atomic batches,
//!   filtered topic fan-out, rejected profiles/batches/stale bindings leaving
//!   siblings unchanged, ready/deferred/session acquisition, and staged
//!   PeekLock + Complete (`PrimaryError::UnstagedReceiveDelete` blocks direct
//!   receive-and-delete; oversized or stale staged deliveries never delete);
//! - on-link settlement outcomes vs management disposition and lock renewal
//!   across real primary failover, wire confirmation separated from owner
//!   application (`ReceiverSettleMode::Second`), full session lifecycle,
//!   `Peek` / `GetSessionState` bounds and held-session checks, and preserving
//!   `PrimaryError::Unknown` without resubmission or reacquisition;
//! - scheduled cancel/activate boundary (hidden placeholders, atomic invalid
//!   cancel batches, current rules at activation, single ready sequence
//!   assignment), bounded `TimerWorker` sweeps across failover and cold store
//!   reopen, saturated-page fairness, duplicate-history/lock/TTL/session
//!   expiry, renewed-grant survival past stale lock-check discovery, no DLQ
//!   activation, and capacity-deferred topic timer rediscovery.

#![cfg_attr(test, recursion_limit = "256")]

#[cfg(target_os = "linux")]
#[path = "local_replicated_server/endpoints.rs"]
mod endpoints;
#[path = "../src/test_deadline.rs"]
mod test_deadline;

use std::{
    error::Error,
    net::SocketAddr,
    num::NonZeroU64,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use amqp::{
    Accepted, AnnotationKey, ApplicationProperties, Array, Attach, Begin, Body,
    ClientConnection as Connection, ClientDelivery, ClientReceiver as Receiver,
    ClientSender as Sender, ClientSession as Session, Close, DeliveryState, Detach, Disposition,
    End, Error as WireError, ErrorCondition, Fields, FilterSet, Flow, Frame, Header, Message,
    MessageAnnotations, MessageId, Modified, Open, OrderedMap, Outcome, Performative, Properties,
    ProtocolHeader, ReceiverSettleMode, Role as WireRole, SenderSettleMode, Source, Symbol, Uuid,
    Value, decode_message, encode_message, read_frame, read_protocol_header, write_frame,
    write_protocol_header,
};
use cluster::{
    CommittedReplay, Journal,
    consensus::{
        ConsensusIdentity, Voter,
        driver::{
            DriverOptions, Role,
            application::ApplicationLimits,
            primary::{
                ForwardOwner, ForwardPlacement, ForwardReport, PrimaryClock, PrimaryError,
                PrimaryOwner, PrimaryReplica, PrimaryRouter,
            },
        },
    },
};
use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, CorrelationFilter, DurableProposal,
    DurableProposalAuthority, EntityBinding, EntityPath, LockToken, MessageContent, MessageInput,
    NamespaceName, QueueConfig, ReceiveMode, RuleFilter, RuleName, SequenceNumber, SqlRuleFilter,
    StateMachine, SubscriptionConfig, SubscriptionName, TIMER_SCAN_LIMIT, Timestamp, TopicConfig,
    topic_accounting::TopicLedger,
};
use protocol_amqp::{
    AmqpListener, AmqpListenerExit, AmqpListenerRetirement, Broker as ProtocolBroker,
    BrokerRejection, RequestControl,
};
use server::{Broker, BrokerHandle, ManualClock, ProposeError, SubmitError, TimerWorker};
use storage::{
    ConsensusBackend, ConsensusFjallStore, Key, MemoryStore, StateStore, Value as StoreValue,
    WriteBatch,
};
use tempfile::TempDir;
use test_deadline::WAIT;
use tokio::{
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::oneshot,
    task::JoinHandle,
    time::{sleep, timeout},
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const NAMESPACE: &str = "tenant";
const SESSION_LOCK_MILLIS: u64 = 30_000;

#[derive(Clone)]
struct CountingClock {
    now: Arc<AtomicU64>,
    samples: Arc<AtomicU64>,
}

impl CountingClock {
    fn new(now: u64) -> Self {
        Self {
            now: Arc::new(AtomicU64::new(now)),
            samples: Arc::default(),
        }
    }

    fn set(&self, now: u64) {
        self.now.store(now, Ordering::SeqCst);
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

struct ClusterPorts {
    #[cfg(target_os = "linux")]
    _lease: endpoints::EndpointLease,
    raft: [SocketAddr; 3],
    forward: [SocketAddr; 3],
}

impl ClusterPorts {
    fn reserve() -> Self {
        #[cfg(target_os = "linux")]
        {
            let lease = endpoints::EndpointLease::reserve().expect("reserve loopback endpoints");
            let addrs = *lease.addresses();
            Self {
                _lease: lease,
                raft: [addrs[0], addrs[1], addrs[2]],
                forward: [addrs[3], addrs[4], addrs[5]],
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let raft_sockets: [_; 3] =
                std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
            let forward_sockets: [_; 3] =
                std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
            let raft = std::array::from_fn(|i| raft_sockets[i].local_addr().unwrap());
            let forward = std::array::from_fn(|i| forward_sockets[i].local_addr().unwrap());
            drop(raft_sockets);
            drop(forward_sockets);
            Self { raft, forward }
        }
    }
}

struct ReplicatedCluster {
    directory: TempDir,
    _ports: ClusterPorts,
    placement: ConsensusIdentity,
    forward_placement: ForwardPlacement,
    options: DriverOptions,
    limits: ApplicationLimits,
    clocks: [CountingClock; 3],
    replicas: [PrimaryReplica; 3],
    owners: [Option<JoinHandle<()>>; 3],
    forwards: [Option<RunningForward>; 3],
    forward_routers: [PrimaryRouter; 3],
    #[cfg(feature = "local-partition-test-support")]
    lose_mutation_reply: [Arc<dyn Fn() + Send + Sync>; 3],
    #[cfg(feature = "local-partition-test-support")]
    mutation_forward_count: [Arc<dyn Fn() -> usize + Send + Sync>; 3],
}

impl ReplicatedCluster {
    async fn start(initial_time: u64, election_ticks: usize) -> Self {
        Self::with_tick(
            initial_time,
            election_ticks,
            Some(Duration::from_millis(30)),
        )
        .await
    }

    async fn with_tick(
        initial_time: u64,
        election_ticks: usize,
        tick_interval: Option<Duration>,
    ) -> Self {
        let directory = TempDir::new().unwrap();
        let ports = ClusterPorts::reserve();
        let namespace = NamespaceName::new(NAMESPACE).unwrap();
        let placement = ConsensusIdentity::new(
            "routing-amqp-timer-fixture".into(),
            "fixed-group".into(),
            namespace,
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: ports.raft[i],
            }),
        )
        .unwrap();
        let forward_placement = ForwardPlacement::new(placement.clone(), ports.forward).unwrap();
        let clocks = std::array::from_fn(|_| CountingClock::new(initial_time));
        let options = DriverOptions {
            tick_interval,
            heartbeat_ticks: 1,
            election_ticks,
            ..DriverOptions::default()
        };
        let mut limits = ApplicationLimits {
            max_originals: 4,
            ..ApplicationLimits::default()
        };
        limits.original_bytes = limits.original_charge().unwrap() * limits.max_originals;

        let started = Self::bind_all(
            directory.path(),
            &placement,
            &forward_placement,
            &options,
            limits,
            &clocks,
            true,
        )
        .await;

        Self {
            directory,
            _ports: ports,
            placement,
            forward_placement,
            options,
            limits,
            clocks,
            replicas: started.replicas,
            owners: started.owners,
            forwards: started.forwards,
            forward_routers: started.forward_routers,
            #[cfg(feature = "local-partition-test-support")]
            lose_mutation_reply: started.lose_mutation_reply,
            #[cfg(feature = "local-partition-test-support")]
            mutation_forward_count: started.mutation_forward_count,
        }
    }

    async fn bind_all(
        root: &Path,
        placement: &ConsensusIdentity,
        forward_placement: &ForwardPlacement,
        options: &DriverOptions,
        limits: ApplicationLimits,
        clocks: &[CountingClock; 3],
        create_new: bool,
    ) -> BoundNodes {
        let mut replicas = Vec::with_capacity(3);
        let mut owners = Vec::with_capacity(3);
        let mut forwards = Vec::with_capacity(3);
        let mut forward_routers = Vec::with_capacity(3);
        #[cfg(feature = "local-partition-test-support")]
        let mut lose_mutation_reply: Vec<Arc<dyn Fn() + Send + Sync>> = Vec::with_capacity(3);
        #[cfg(feature = "local-partition-test-support")]
        let mut mutation_forward_count: Vec<Arc<dyn Fn() -> usize + Send + Sync>> =
            Vec::with_capacity(3);

        for (slot, voter) in placement.voters().iter().enumerate() {
            let store = root.join(format!("store-{}", voter.id));
            let (mut owner, replica) = PrimaryOwner::bind(
                placement.clone(),
                voter.id,
                options.clone(),
                limits,
                clocks[slot].primary(),
                create_new,
                || {
                    if create_new {
                        ConsensusFjallStore::open(&store)
                    } else {
                        ConsensusFjallStore::reopen(&store)
                    }
                },
            )
            .await
            .unwrap();
            let (forward_owner, router) =
                ForwardOwner::bind(forward_placement.clone(), replica.clone())
                    .await
                    .unwrap();
            #[cfg(feature = "local-partition-test-support")]
            {
                lose_mutation_reply.push(Arc::new(forward_owner.mutation_reply_loss()));
                mutation_forward_count.push(Arc::new(forward_owner.mutation_forward_count()));
            }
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

        BoundNodes {
            replicas: replicas.try_into().ok().unwrap(),
            owners: owners.try_into().ok().unwrap(),
            forwards: forwards.try_into().ok().unwrap(),
            forward_routers: forward_routers.try_into().ok().unwrap(),
            #[cfg(feature = "local-partition-test-support")]
            lose_mutation_reply: lose_mutation_reply.try_into().ok().unwrap(),
            #[cfg(feature = "local-partition-test-support")]
            mutation_forward_count: mutation_forward_count.try_into().ok().unwrap(),
        }
    }

    fn set_all_clocks(&self, now: u64) {
        for clock in &self.clocks {
            clock.set(now);
        }
    }

    fn forward_router(&self, slot: usize) -> PrimaryRouter {
        self.forward_routers[slot].clone()
    }

    fn store_path(&self, slot: usize) -> std::path::PathBuf {
        self.directory.path().join(format!("store-{}", slot + 1))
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

    async fn sync_living_followers_to(&self, leader_slot: usize) {
        let target = self.replicas[leader_slot].status().applied_ordinal;
        wait_for("living followers caught up to leader ordinal", || {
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

    async fn failover_from(&mut self, leader_slot: usize) -> usize {
        self.sync_living_followers_to(leader_slot).await;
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
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("surviving majority elected a successor primary");
        let leader = elected.unwrap();
        self.sync_living_followers_to(leader).await;
        leader
    }

    async fn stop_all_nodes(&mut self) {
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

    /// Cold-reopens every Fjall store on the same placement and returns the
    /// newly elected leader slot once all three voters have caught up.
    async fn reopen_all(&mut self, reopen_time: u64, campaign_slot: usize) -> usize {
        self.stop_all_nodes().await;
        self.set_all_clocks(reopen_time);
        let reopened = Self::bind_all(
            self.directory.path(),
            &self.placement,
            &self.forward_placement,
            &self.options,
            self.limits,
            &self.clocks,
            false,
        )
        .await;
        self.replicas = reopened.replicas;
        self.owners = reopened.owners;
        self.forwards = reopened.forwards;
        self.forward_routers = reopened.forward_routers;
        #[cfg(feature = "local-partition-test-support")]
        {
            self.lose_mutation_reply = reopened.lose_mutation_reply;
            self.mutation_forward_count = reopened.mutation_forward_count;
        }
        self.replicas[campaign_slot]
            .campaign()
            .unwrap()
            .wait()
            .await
            .unwrap();
        let mut elected = None;
        timeout(WAIT, async {
            loop {
                for (slot, replica) in self.replicas.iter().enumerate() {
                    let status = replica.driver_status();
                    if status.role == Role::Leader
                        && status.applied > 0
                        && status.applied == status.observed_last
                    {
                        elected = Some(slot);
                        return;
                    }
                    if let Ok(mut receipt) = replica.tick() {
                        let _ = receipt.wait().await;
                    }
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("reopened cluster elected a primary");
        let leader = elected.unwrap();
        self.sync_living_followers_to(leader).await;
        leader
    }

    async fn finish_and_keep_dir(mut self) -> TempDir {
        self.stop_all_nodes().await;
        self.directory
    }
}

struct BoundNodes {
    replicas: [PrimaryReplica; 3],
    owners: [Option<JoinHandle<()>>; 3],
    forwards: [Option<RunningForward>; 3],
    forward_routers: [PrimaryRouter; 3],
    #[cfg(feature = "local-partition-test-support")]
    lose_mutation_reply: [Arc<dyn Fn() + Send + Sync>; 3],
    #[cfg(feature = "local-partition-test-support")]
    mutation_forward_count: [Arc<dyn Fn() -> usize + Send + Sync>; 3],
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

async fn stop_broker(broker: Broker) {
    tokio::task::spawn_blocking(move || drop(broker))
        .await
        .expect("broker stopped cleanly");
}

struct RunningAmqp {
    address: SocketAddr,
    retirement: AmqpListenerRetirement,
    task: JoinHandle<Result<(), String>>,
}

impl RunningAmqp {
    async fn start<B: ProtocolBroker>(broker: B) -> TestResult<Self> {
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let address = socket.local_addr()?;
        let namespace = NamespaceName::new(NAMESPACE)?;
        let mut service = AmqpListener::new(broker, namespace).into_tcp_service(socket);
        let retirement = service.retirement_handle();
        let task = tokio::spawn(async move {
            service.serve().await;
            service.finish().await;
            match service.take_exit() {
                Some(AmqpListenerExit::Complete(Ok(()))) => Ok(()),
                Some(AmqpListenerExit::Complete(Err(error))) => Err(error.to_string()),
                _ => Err("AMQP listener did not drain cleanly".into()),
            }
        });
        Ok(Self {
            address,
            retirement,
            task,
        })
    }

    async fn connect(&self, container_id: &str) -> TestResult<Connection> {
        Ok(timeout(
            WAIT,
            Connection::builder()
                .container_id(container_id)
                .open(format!("amqp://{}", self.address).as_str()),
        )
        .await??)
    }

    async fn stop(self) -> TestResult {
        self.retirement.request();
        timeout(WAIT, self.task).await???;
        Ok(())
    }
}

/// Reads persisted committed originals from a closed format-4 replica store
/// without opening or mutating the database on disk.
fn persisted_proposals(
    path: &Path,
) -> TestResult<(Vec<DurableProposal>, StateMachine<MemoryStore>)> {
    let store = ConsensusFjallStore::reopen(path)?;
    let mut cursor = Vec::new();
    let mut rows: Vec<(Key, StoreValue)> = Vec::new();
    loop {
        let page = store.scan_from(b"", &cursor, 64)?;
        let Some((last, _)) = page.last() else {
            break;
        };
        assert!(
            rows.len() + page.len() <= 32_768,
            "fixture store exceeded inspection row bound"
        );
        cursor = last.clone();
        cursor.push(0);
        rows.extend(page);
    }
    let mut batch = WriteBatch::default();
    for (key, value) in rows {
        if matches!(key[0], 0..=0x11 | 0xf0 | 0xf1) {
            batch.push_put(key, value);
        }
    }
    let mirror = MemoryStore::default();
    mirror.apply(batch)?;
    let replay = CommittedReplay::open(mirror.clone())?;
    let applied = replay.applied_index()?;
    assert!(applied > 0);
    let journal = Journal::open(mirror.clone())?;
    let mut proposals = Vec::new();
    for start in (1..=applied).step_by(64) {
        for entry in journal.read_committed(start, 64)? {
            if entry.index() <= applied {
                proposals.push(DurableProposal::decode(entry.payload())?);
            }
        }
    }
    assert_eq!(proposals.len() as u64, applied);
    Ok((proposals, StateMachine::new(mirror)))
}

/// Constructs a genuine owner-created generation-2 `EntityBinding` for a queue
/// on a throwaway in-memory machine, so tests can submit an authentic stale
/// binding against a generation-1 replicated cluster.
fn make_gen2_queue_binding(
    namespace: &NamespaceName,
    entity: &EntityPath,
) -> TestResult<EntityBinding> {
    let machine = StateMachine::new(MemoryStore::default());
    let apply = |at_millis: u64, kind| {
        machine.apply(&Command::new(
            namespace.clone(),
            entity.clone(),
            Timestamp::from_millis(at_millis),
            kind,
        ))
    };
    assert_eq!(
        apply(
            10,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            }
        )?,
        CommandOutcome::QueueCreated
    );
    let gen1 = machine.bind_entity(namespace, entity)?;
    assert_eq!(gen1.generation(), 1);
    let started = machine.apply_bound(&domain::BoundCommand::new(
        gen1,
        Command::new(
            namespace.clone(),
            entity.clone(),
            Timestamp::from_millis(20),
            CommandKind::BeginEntityRetirement,
        ),
    ))?;
    assert_eq!(
        started,
        CommandOutcome::EntityRetirementStarted { generation: 1 }
    );
    let mut step_at = 30;
    loop {
        let progress = apply(
            step_at,
            CommandKind::ContinueEntityRetirement { generation: 1 },
        )?;
        step_at += 10;
        if matches!(
            progress,
            CommandOutcome::EntityRetirementProgress { complete: true, .. }
        ) {
            break;
        }
    }
    assert_eq!(
        apply(
            step_at,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            }
        )?,
        CommandOutcome::QueueCreated
    );
    let gen2 = machine.bind_entity(namespace, entity)?;
    assert_eq!(gen2.generation(), 2);
    Ok(gen2)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FaultTarget {
    AcceptSession,
    RenewSessionLock,
    Complete,
    Peek,
    GetSessionState,
}

impl FaultTarget {
    fn matches(self, kind: &CommandKind) -> bool {
        match (self, kind) {
            (Self::AcceptSession, CommandKind::AcceptSession { .. }) => true,
            (Self::RenewSessionLock, CommandKind::RenewSessionLock { .. }) => true,
            (Self::Complete, CommandKind::Complete { .. }) => true,
            (Self::Complete, CommandKind::SessionDelivery(delivery)) => {
                matches!(delivery.operation(), CommandKind::Complete { .. })
            }
            (Self::Peek, CommandKind::Peek { .. }) => true,
            (Self::GetSessionState, CommandKind::GetSessionState { .. }) => true,
            _ => false,
        }
    }
}

#[derive(Default)]
struct FaultState {
    stale_binding: Mutex<Option<EntityBinding>>,
    next_rejection: Mutex<Option<(FaultTarget, BrokerRejection)>>,
    accept_attempts: AtomicUsize,
    renew_attempts: AtomicUsize,
    complete_attempts: AtomicUsize,
    peek_attempts: AtomicUsize,
    get_state_attempts: AtomicUsize,
}

#[derive(Clone)]
struct FaultBroker {
    inner: BrokerHandle,
    state: Arc<FaultState>,
}

impl FaultBroker {
    fn new(inner: BrokerHandle) -> Self {
        Self {
            inner,
            state: Arc::new(FaultState::default()),
        }
    }

    fn set_stale_binding(&self, binding: Option<EntityBinding>) {
        *self.state.stale_binding.lock().unwrap() = binding;
    }

    fn arm_rejection(&self, target: FaultTarget, rejection: BrokerRejection) {
        *self.state.next_rejection.lock().unwrap() = Some((target, rejection));
    }

    fn attempts(&self, target: FaultTarget) -> usize {
        match target {
            FaultTarget::AcceptSession => self.state.accept_attempts.load(Ordering::SeqCst),
            FaultTarget::RenewSessionLock => self.state.renew_attempts.load(Ordering::SeqCst),
            FaultTarget::Complete => self.state.complete_attempts.load(Ordering::SeqCst),
            FaultTarget::Peek => self.state.peek_attempts.load(Ordering::SeqCst),
            FaultTarget::GetSessionState => self.state.get_state_attempts.load(Ordering::SeqCst),
        }
    }

    fn record_and_check(&self, kind: &CommandKind) -> Option<BrokerRejection> {
        if FaultTarget::AcceptSession.matches(kind) {
            self.state.accept_attempts.fetch_add(1, Ordering::SeqCst);
        } else if FaultTarget::RenewSessionLock.matches(kind) {
            self.state.renew_attempts.fetch_add(1, Ordering::SeqCst);
        } else if FaultTarget::Complete.matches(kind) {
            self.state.complete_attempts.fetch_add(1, Ordering::SeqCst);
        } else if FaultTarget::Peek.matches(kind) {
            self.state.peek_attempts.fetch_add(1, Ordering::SeqCst);
        } else if FaultTarget::GetSessionState.matches(kind) {
            self.state.get_state_attempts.fetch_add(1, Ordering::SeqCst);
        }
        let mut guard = self.state.next_rejection.lock().unwrap();
        if let Some((target, _)) = guard.as_ref()
            && target.matches(kind)
        {
            return guard.take().map(|(_, rejection)| rejection);
        }
        None
    }
}

impl ProtocolBroker for FaultBroker {
    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, BrokerRejection> {
        if let Some(binding) = self.state.stale_binding.lock().unwrap().clone()
            && binding.target() == &entity
        {
            return Ok(binding);
        }
        ProtocolBroker::bind_entity(&self.inner, namespace, entity).await
    }

    async fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, BrokerRejection> {
        control.check_pre_admission()?;
        if let Some(binding) = self.state.stale_binding.lock().unwrap().clone()
            && binding.target() == &entity
        {
            return Ok(binding);
        }
        ProtocolBroker::bind_entity_with_control(&self.inner, namespace, entity, control).await
    }

    async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        if let Some(rejection) = self.record_and_check(&kind) {
            return Err(rejection);
        }
        ProtocolBroker::submit_bound(&self.inner, binding, kind).await
    }

    async fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        control.check_pre_admission()?;
        if let Some(rejection) = self.record_and_check(&kind) {
            return Err(rejection);
        }
        ProtocolBroker::submit_bound_with_control(&self.inner, binding, kind, control).await
    }

    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        if let Some(rejection) = self.record_and_check(&kind) {
            return Err(rejection);
        }
        ProtocolBroker::submit(&self.inner, namespace, entity, kind).await
    }

    async fn submit_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        control.check_pre_admission()?;
        if let Some(rejection) = self.record_and_check(&kind) {
            return Err(rejection);
        }
        ProtocolBroker::submit_with_control(&self.inner, namespace, entity, kind, control).await
    }

    fn deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl std::future::Future<Output = ()> + Send {
        ProtocolBroker::deliverable(&self.inner, namespace, entity)
    }
}

struct ManagementClient {
    requests: Sender,
    responses: Receiver,
    reply_to: String,
    next_id: u64,
}

impl ManagementClient {
    async fn attach(
        session: &mut Session,
        entity: &str,
        tag: &str,
        max_reply_size: Option<u64>,
    ) -> TestResult<Self> {
        let node = format!("{entity}/$management");
        let reply_to = format!("{tag}-replies");
        let responses = Receiver::builder()
            .name(format!("{tag}-mgmt-resp"))
            .source(node.as_str())
            .target(reply_to.as_str())
            .max_message_size(max_reply_size)
            .attach(session)
            .await?;
        let requests = Sender::attach(session, format!("{tag}-mgmt-req"), node.as_str()).await?;
        Ok(Self {
            requests,
            responses,
            reply_to,
            next_id: 0,
        })
    }

    async fn call(
        &mut self,
        operation: &str,
        associated_link: Option<&str>,
        body: OrderedMap<Value, Value>,
    ) -> TestResult<(i32, Message)> {
        self.next_id += 1;
        let id = format!("{operation}-{}", self.next_id);
        let mut props =
            ApplicationProperties::builder().insert(protocol_amqp::OPERATION_PROPERTY, operation);
        if let Some(link) = associated_link {
            props = props.insert(protocol_amqp::ASSOCIATED_LINK_NAME_PROPERTY, link);
        }
        let request = Message::builder()
            .properties(Properties {
                message_id: Some(id.clone().into()),
                reply_to: Some(self.reply_to.clone()),
                ..Properties::default()
            })
            .application_properties(props.build())
            .body(Body::Value(Value::Map(body)))
            .build();
        assert!(matches!(
            timeout(WAIT, self.requests.send(request)).await??,
            Outcome::Accepted(_)
        ));
        let delivery = timeout(WAIT, self.responses.recv()).await??;
        let message = delivery.message().clone();
        self.responses.accept(&delivery).await?;
        assert_eq!(
            message
                .properties
                .as_ref()
                .and_then(|p| p.correlation_id.clone()),
            Some(id.into())
        );
        let Some(Value::Int(status)) = message
            .application_properties
            .as_ref()
            .and_then(|p| p.get(protocol_amqp::STATUS_CODE_PROPERTY))
        else {
            return Err(format!("missing status-code in management reply: {message:?}").into());
        };
        Ok((*status, message))
    }

    async fn close(self) -> TestResult {
        self.requests.close().await?;
        self.responses.close().await?;
        Ok(())
    }
}

/// Raw AMQP 1.0 peer for testing `ReceiverSettleMode::Second` confirmation
/// separation and absent `max-message-size` pre-settled direct refusal.
struct RawAmqpPeer {
    stream: TcpStream,
    received: u32,
}

impl RawAmqpPeer {
    async fn connect(address: SocketAddr, container_id: &str) -> TestResult<Self> {
        let mut stream = timeout(WAIT, TcpStream::connect(address)).await??;
        write_protocol_header(&mut stream, ProtocolHeader::AMQP).await?;
        assert_eq!(
            read_protocol_header(&mut stream).await?,
            ProtocolHeader::AMQP
        );
        let mut peer = Self {
            stream,
            received: 0,
        };
        peer.write(0, Performative::Open(Open::new(container_id)))
            .await?;
        assert!(matches!(peer.read(0).await?.0, Performative::Open(_)));
        peer.write(0, Performative::Begin(Begin::default())).await?;
        assert!(matches!(peer.read(0).await?.0, Performative::Begin(_)));
        Ok(peer)
    }

    async fn write(&mut self, channel: u16, performative: Performative) -> TestResult {
        timeout(
            WAIT,
            write_frame(
                &mut self.stream,
                &Frame::Amqp {
                    channel,
                    performative: Some(performative),
                    payload: Vec::new(),
                },
            ),
        )
        .await??;
        Ok(())
    }

    async fn read(&mut self, expected_channel: u16) -> TestResult<(Performative, Vec<u8>)> {
        timeout(WAIT, async {
            loop {
                match read_frame(&mut self.stream).await? {
                    Frame::Amqp {
                        performative: None | Some(Performative::Flow(_)),
                        ..
                    } => {}
                    Frame::Amqp {
                        channel,
                        performative: Some(performative),
                        payload,
                    } => {
                        assert_eq!(channel, expected_channel);
                        return Ok::<_, Box<dyn Error>>((performative, payload));
                    }
                    other => return Err(format!("unexpected raw AMQP frame: {other:?}").into()),
                }
            }
        })
        .await?
    }

    async fn attach_receiver(
        &mut self,
        name: &str,
        address: &str,
        snd_settle_mode: SenderSettleMode,
        rcv_settle_mode: ReceiverSettleMode,
        max_message_size: Option<u64>,
    ) -> TestResult {
        let attach = Attach {
            name: name.into(),
            handle: 0,
            role: WireRole::Receiver,
            snd_settle_mode,
            rcv_settle_mode,
            source: Some(Source::builder().address(address).build()),
            target: None,
            unsettled: None,
            incomplete_unsettled: false,
            initial_delivery_count: None,
            max_message_size,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        };
        self.write(0, Performative::Attach(Box::new(attach)))
            .await?;
        assert!(matches!(self.read(0).await?.0, Performative::Attach(_)));
        Ok(())
    }

    async fn grant_one_credit(&mut self) -> TestResult {
        let flow = Flow {
            next_incoming_id: Some(self.received),
            incoming_window: 2048,
            outgoing_window: 2048,
            handle: Some(0),
            delivery_count: Some(self.received),
            link_credit: Some(1),
            ..Flow::default()
        };
        self.write(0, Performative::Flow(flow)).await
    }

    async fn recv_transfer(&mut self) -> TestResult<(u32, Message)> {
        self.grant_one_credit().await?;
        let mut payload = Vec::new();
        let mut delivery_id = None;
        loop {
            let (Performative::Transfer(transfer), chunk) = self.read(0).await? else {
                return Err("expected Transfer frame".into());
            };
            if delivery_id.is_none() {
                delivery_id = transfer.delivery_id;
            }
            payload.extend_from_slice(&chunk);
            if !transfer.more {
                break;
            }
        }
        self.received += 1;
        let id = delivery_id.ok_or("Transfer omitted delivery_id")?;
        Ok((id, decode_message(&payload)?))
    }

    async fn send_unsettled_accept_and_read_confirmation(
        &mut self,
        delivery_id: u32,
    ) -> TestResult<DeliveryState> {
        self.write(
            0,
            Performative::Disposition(Disposition {
                role: WireRole::Receiver,
                first: delivery_id,
                last: None,
                settled: false,
                state: Some(DeliveryState::Accepted(Accepted)),
                batchable: false,
            }),
        )
        .await?;
        let (Performative::Disposition(disposition), _) = self.read(0).await? else {
            return Err("expected confirmation Disposition frame".into());
        };
        assert_eq!(disposition.role, WireRole::Sender);
        assert_eq!(disposition.first, delivery_id);
        assert!(
            disposition.settled,
            "server confirmation must settle delivery"
        );
        disposition
            .state
            .ok_or_else(|| "confirmation Disposition omitted state".into())
    }

    async fn close(mut self) -> TestResult {
        self.write(
            0,
            Performative::Detach(Detach {
                handle: 0,
                closed: true,
                error: None,
            }),
        )
        .await?;
        let _ = self.read(0).await;
        self.write(0, Performative::End(End::default())).await?;
        self.write(0, Performative::Close(Close::default())).await?;
        Ok(())
    }
}

fn amqp_map<const N: usize>(entries: [(&str, Value); N]) -> OrderedMap<Value, Value> {
    let mut map = OrderedMap::new();
    for (k, v) in entries {
        map.insert(Value::String(k.to_owned()), v);
    }
    map
}

fn make_message(
    id: &str,
    payload: &[u8],
    subject: Option<&str>,
    session_id: Option<&str>,
    props: &[(&str, Value)],
    scheduled_at: Option<i64>,
) -> Message {
    let mut app_props = ApplicationProperties::default();
    for (k, v) in props {
        app_props.insert(*k, v.clone());
    }
    let mut message = Message::builder()
        .properties(Properties {
            message_id: Some(id.to_owned().into()),
            subject: subject.map(str::to_owned),
            group_id: session_id.map(str::to_owned),
            ..Properties::default()
        })
        .application_properties(app_props)
        .body(Body::Data(vec![payload.to_vec().into()]))
        .build();
    if let Some(enqueue_at) = scheduled_at {
        let mut annotations = MessageAnnotations::default();
        annotations.insert(
            "x-opt-scheduled-enqueue-time",
            Value::Timestamp(enqueue_at.into()),
        );
        message.message_annotations = Some(annotations);
    }
    message
}

fn service_bus_batch(children: &[Message]) -> TestResult<Message> {
    let sections = children
        .iter()
        .map(encode_message)
        .map(|encoded| encoded.map(Into::into))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Message::builder().body(Body::Data(sections)).build())
}

fn text_of(message: &Message) -> String {
    match &message.body {
        Body::Data(sections) => sections
            .iter()
            .flat_map(|s| s.iter().copied())
            .map(char::from)
            .collect(),
        _ => String::new(),
    }
}

fn message_id_of(message: &Message) -> Option<String> {
    match message.properties.as_ref()?.message_id.as_ref()? {
        MessageId::String(id) => Some(id.clone()),
        _ => None,
    }
}

fn sequence_of(message: &Message) -> i64 {
    match message
        .message_annotations
        .as_ref()
        .and_then(|a| a.get(&AnnotationKey::from("x-opt-sequence-number")))
    {
        Some(Value::Long(seq)) => *seq,
        other => panic!("expected x-opt-sequence-number annotation, got {other:?}"),
    }
}

fn lock_token_uuid(delivery: &ClientDelivery) -> Uuid {
    match delivery
        .message()
        .delivery_annotations
        .as_ref()
        .and_then(|a| a.get(&AnnotationKey::from("x-opt-lock-token")))
    {
        Some(Value::Uuid(token)) => token.clone(),
        other => panic!("expected x-opt-lock-token delivery annotation, got {other:?}"),
    }
}

fn app_prop<'a>(message: &'a Message, name: &str) -> Option<&'a Value> {
    message
        .application_properties
        .as_ref()
        .and_then(|props| props.get(name))
}

fn error_condition_of(response: &Message) -> Option<&str> {
    match response
        .application_properties
        .as_ref()
        .and_then(|props| props.get(protocol_amqp::ERROR_CONDITION_PROPERTY))
    {
        Some(Value::String(condition)) => Some(condition.as_str()),
        Some(Value::Symbol(condition)) => Some(condition.as_str()),
        _ => None,
    }
}

fn decode_response_messages(response: &Message) -> TestResult<Vec<(Message, Option<Uuid>)>> {
    let Body::Value(Value::Map(map)) = &response.body else {
        return Err(format!("expected map body in response, got {:?}", response.body).into());
    };
    let Some(Value::List(entries)) = map.get(&Value::String("messages".into())) else {
        return Err(format!("missing messages list in response: {map:?}").into());
    };
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let Value::Map(item) = entry else {
            return Err("message entry must be a map".into());
        };
        let Some(Value::Binary(encoded)) = item.get(&Value::String("message".into())) else {
            return Err("message entry omitted encoded bytes".into());
        };
        let token = match item.get(&Value::String("lock-token".into())) {
            Some(Value::Uuid(uuid)) => Some(uuid.clone()),
            _ => None,
        };
        out.push((decode_message(encoded)?, token));
    }
    Ok(out)
}

fn schedule_entry(message_id: &str, message: &Message) -> TestResult<Value> {
    let mut entry = OrderedMap::new();
    entry.insert(
        Value::String("message".into()),
        Value::Binary(encode_message(message)?.into()),
    );
    entry.insert(
        Value::String("message-id".into()),
        Value::String(message_id.to_owned()),
    );
    if let Some(session_id) = message
        .properties
        .as_ref()
        .and_then(|p| p.group_id.as_ref())
    {
        entry.insert(
            Value::String("session-id".into()),
            Value::String(session_id.clone()),
        );
    }
    Ok(Value::Map(entry))
}

fn sequence_numbers_from_response(response: &Message) -> TestResult<Vec<i64>> {
    let Body::Value(Value::Map(body)) = &response.body else {
        return Err("schedule response must carry a map body".into());
    };
    let Some(Value::Array(values)) = body.get(&Value::String("sequence-numbers".into())) else {
        return Err("schedule response omitted sequence-numbers".into());
    };
    values
        .iter()
        .map(|value| match value {
            Value::Long(seq) => Ok(*seq),
            _ => Err("sequence number was not an AMQP long".into()),
        })
        .collect()
}

fn session_source(queue: &str, session_id: Option<&str>) -> Source {
    let mut filter = FilterSet::default();
    filter.insert(
        Symbol::from(protocol_amqp::SESSION_FILTER),
        match session_id {
            Some(id) => Value::String(id.to_owned()),
            None => Value::Null,
        },
    );
    Source::builder().address(queue).filter(filter).build()
}

fn granted_session_id(receiver: &Receiver) -> Option<String> {
    match receiver
        .source()
        .as_ref()?
        .filter
        .as_ref()?
        .get(&Symbol::from(protocol_amqp::SESSION_FILTER))?
    {
        Value::String(id) => Some(id.clone()),
        _ => None,
    }
}

async fn peek_ids(handle: &BrokerHandle, entity: &str) -> TestResult<Vec<String>> {
    let CommandOutcome::Peeked(rows) = handle
        .submit(
            NamespaceName::new(NAMESPACE)?,
            EntityPath::new(entity)?,
            CommandKind::Peek {
                from_sequence: SequenceNumber::new(0),
                max_messages: 256,
                session: None,
            },
        )
        .await?
    else {
        return Err("expected Peeked outcome".into());
    };
    Ok(rows.into_iter().map(|d| d.message_id).collect())
}

async fn run_sweep_once(handle: &BrokerHandle) -> TestResult<server::SweepReport> {
    let handle = handle.clone();
    Ok(tokio::task::spawn_blocking(move || TimerWorker::new(&handle).sweep_once()).await??)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingress_batch_filtered_fanout_refusals_and_staged_receive_delete() -> TestResult {
    let cluster = ReplicatedCluster::start(1_000, 300).await;
    cluster.wait_for_leader(0).await;

    let ns = NamespaceName::new(NAMESPACE)?;
    // Follower ingress on voter 2 forwards over real loopback transport to voter 1.
    let follower_broker = Broker::spawn_replicated(cluster.forward_router(1), Handle::current());
    let handle = follower_broker.handle();

    // Provision queues, session queue, small-message queue, sibling sentinel, and filtered topic.
    for (name, config) in [
        ("orders", QueueConfig::default()),
        ("sibling", QueueConfig::default()),
        (
            "sessions",
            QueueConfig {
                requires_session: true,
                lock_duration_millis: SESSION_LOCK_MILLIS,
                ..QueueConfig::default()
            },
        ),
        (
            "small",
            QueueConfig {
                max_message_bytes: 256,
                ..QueueConfig::default()
            },
        ),
    ] {
        assert_eq!(
            handle
                .submit(
                    ns.clone(),
                    EntityPath::new(name)?,
                    CommandKind::CreateQueue { config },
                )
                .await?,
            CommandOutcome::QueueCreated
        );
    }
    let topic = EntityPath::new("events")?;
    assert_eq!(
        handle
            .submit(
                ns.clone(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )
            .await?,
        CommandOutcome::TopicCreated
    );
    for (sub_name, filter) in [
        (
            "sql-high",
            RuleFilter::Sql(SqlRuleFilter::new("priority >= 5 AND region = 'west'")),
        ),
        (
            "corr-billing",
            RuleFilter::Correlation(CorrelationFilter {
                subject: Some("billing.created".into()),
                ..CorrelationFilter::default()
            }),
        ),
        (
            "nomatch",
            RuleFilter::Correlation(CorrelationFilter {
                subject: Some("never.matches".into()),
                ..CorrelationFilter::default()
            }),
        ),
    ] {
        let sub = SubscriptionName::new(sub_name)?;
        handle
            .submit(
                ns.clone(),
                topic.clone(),
                CommandKind::CreateSubscription {
                    name: sub.clone(),
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;
        let sub_path = topic.subscription(&sub)?;
        handle
            .submit(
                ns.clone(),
                sub_path.clone(),
                CommandKind::DeleteRule {
                    name: RuleName::new(domain::DEFAULT_RULE_NAME)?,
                },
            )
            .await?;
        handle
            .submit(
                ns.clone(),
                sub_path,
                CommandKind::CreateRule {
                    name: RuleName::new("filter")?,
                    filter,
                },
            )
            .await?;
    }

    // Seed sibling sentinel message to verify unrelated state stays untouched across refusals.
    handle
        .submit(
            ns.clone(),
            EntityPath::new("sibling")?,
            CommandKind::Send {
                message_id: "sibling-sentinel".into(),
                body: b"untouched".to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
        .await?;

    let fault_broker = FaultBroker::new(handle.clone());
    let amqp = RunningAmqp::start(fault_broker.clone()).await?;
    let mut conn = amqp.connect("box1-client").await?;
    let mut session = Session::begin(&mut conn).await?;

    // 1. Atomic queue batch send over follower AMQP ingress.
    let mut order_sender = Sender::attach(&mut session, "order-batch-sender", "orders").await?;
    let batch_children = [
        make_message("b-1", b"one", None, None, &[], None),
        make_message("b-2", &[b'2'; 320], None, None, &[], None),
        make_message("b-3", b"three", None, None, &[], None),
    ];
    assert!(matches!(
        order_sender
            .send_with_format(
                service_bus_batch(&batch_children)?,
                protocol_amqp::SERVICE_BUS_BATCH_MESSAGE_FORMAT,
            )
            .await?,
        Outcome::Accepted(_)
    ));
    assert_eq!(peek_ids(&handle, "orders").await?, ["b-1", "b-2", "b-3"]);
    assert_eq!(peek_ids(&handle, "sibling").await?, ["sibling-sentinel"]);

    // 2. Filtered topic fan-out (SQL + Correlation + unmatched) via single & batch sends.
    let mut topic_sender = Sender::attach(&mut session, "topic-sender", "events").await?;
    let fanout_batch = [
        make_message(
            "t-both",
            b"both",
            Some("billing.created"),
            None,
            &[
                ("priority", Value::Int(9)),
                ("region", Value::String("west".into())),
            ],
            None,
        ),
        make_message(
            "t-sql-only",
            b"sql",
            Some("other.event"),
            None,
            &[
                ("priority", Value::Int(5)),
                ("region", Value::String("west".into())),
            ],
            None,
        ),
        make_message(
            "t-none",
            b"none",
            Some("other.event"),
            None,
            &[
                ("priority", Value::Int(1)),
                ("region", Value::String("east".into())),
            ],
            None,
        ),
    ];
    assert!(matches!(
        topic_sender
            .send_with_format(
                service_bus_batch(&fanout_batch)?,
                protocol_amqp::SERVICE_BUS_BATCH_MESSAGE_FORMAT,
            )
            .await?,
        Outcome::Accepted(_)
    ));
    assert_eq!(
        peek_ids(&handle, "events/subscriptions/sql-high").await?,
        ["t-both", "t-sql-only"]
    );
    assert_eq!(
        peek_ids(&handle, "events/subscriptions/corr-billing").await?,
        ["t-both"]
    );
    assert!(
        peek_ids(&handle, "events/subscriptions/nomatch")
            .await?
            .is_empty()
    );
    assert_eq!(peek_ids(&handle, "sibling").await?, ["sibling-sentinel"]);

    // 3. Rejected profile, invalid/oversized batch, and stale binding leave state & siblings intact.
    let mut session_sender = Sender::attach(&mut session, "session-sender", "sessions").await?;
    let profile_rejected = session_sender
        .send(make_message(
            "missing-session",
            b"bad",
            None,
            None,
            &[],
            None,
        ))
        .await?;
    assert!(
        matches!(
            &profile_rejected,
            Outcome::Rejected(rejected)
                if rejected
                    .error
                    .as_ref()
                    .is_some_and(|e| e.condition.as_symbol() == Symbol::from(protocol_amqp::NOT_ALLOWED))
        ),
        "non-session send to session queue must be rejected: {profile_rejected:?}"
    );
    assert!(peek_ids(&handle, "sessions").await?.is_empty());

    let mut small_sender = Sender::attach(&mut session, "small-sender", "small").await?;
    let oversized_batch = [
        make_message("small-ok", b"ok", None, None, &[], None),
        make_message("small-huge", &[b'x'; 512], None, None, &[], None),
    ];
    let oversized_outcome = small_sender
        .send_with_format(
            service_bus_batch(&oversized_batch)?,
            protocol_amqp::SERVICE_BUS_BATCH_MESSAGE_FORMAT,
        )
        .await?;
    assert!(
        matches!(
            &oversized_outcome,
            Outcome::Rejected(rejected)
                if rejected
                    .error
                    .as_ref()
                    .is_some_and(|e| e.condition.as_symbol() == Symbol::from(protocol_amqp::MESSAGE_SIZE_EXCEEDED))
        ),
        "batch with one oversized child must fail atomically: {oversized_outcome:?}"
    );
    assert!(
        peek_ids(&handle, "small").await?.is_empty(),
        "atomic batch rejection must not persist earlier valid children"
    );

    let malformed_batch = Message::builder()
        .body(Body::Value(Value::String("not-data-sections".into())))
        .build();
    let malformed_outcome = order_sender
        .send_with_format(
            malformed_batch,
            protocol_amqp::SERVICE_BUS_BATCH_MESSAGE_FORMAT,
        )
        .await?;
    assert!(matches!(malformed_outcome, Outcome::Rejected(_)));
    assert_eq!(peek_ids(&handle, "orders").await?, ["b-1", "b-2", "b-3"]);

    // Genuine generation-2 stale binding refused directly AND over live AMQP ingress.
    let stale_orders = make_gen2_queue_binding(&ns, &EntityPath::new("orders")?)?;
    assert_eq!(
        handle
            .submit_bound(
                stale_orders.clone(),
                CommandKind::Send {
                    message_id: "stale-direct".into(),
                    body: b"nope".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::StaleEntityBinding
        )))
    );
    fault_broker.set_stale_binding(Some(stale_orders));
    let mut stale_sender = Sender::attach(&mut session, "stale-sender", "orders").await?;
    fault_broker.set_stale_binding(None);
    let stale_outcome = stale_sender
        .send(make_message("stale-amqp", b"nope", None, None, &[], None))
        .await?;
    assert!(
        matches!(
            &stale_outcome,
            Outcome::Rejected(rejected)
                if rejected
                    .error
                    .as_ref()
                    .is_some_and(|e| e.condition.as_symbol() == Symbol::from(protocol_amqp::NOT_FOUND))
        ),
        "stale binding send must reject with not-found: {stale_outcome:?}"
    );
    stale_sender.close().await?;
    assert_eq!(peek_ids(&handle, "orders").await?, ["b-1", "b-2", "b-3"]);
    assert_eq!(peek_ids(&handle, "sibling").await?, ["sibling-sentinel"]);

    // 4. Ready, deferred, and held-session acquisition matched to applied results.
    let mut order_rx = Receiver::attach(&mut session, "order-rx", "orders").await?;
    let d1 = timeout(WAIT, order_rx.recv()).await??;
    assert_eq!(message_id_of(d1.message()).as_deref(), Some("b-1"));
    assert_eq!(text_of(d1.message()), "one");
    order_rx.accept(&d1).await?;

    let d2 = timeout(WAIT, order_rx.recv()).await??;
    assert_eq!(message_id_of(d2.message()).as_deref(), Some("b-2"));
    let d2_seq = sequence_of(d2.message());
    order_rx
        .modify(
            &d2,
            Modified {
                undeliverable_here: Some(true),
                ..Modified::default()
            },
        )
        .await?;
    order_rx.close().await?;

    // Deferred PeekLock acquisition + oversized staged ReceiveAndDelete refusal + bounded staged delete.
    let mut small_mgmt =
        ManagementClient::attach(&mut session, "orders", "orders-small", Some(350)).await?;
    let (oversized_def_status, oversized_def_msg) = small_mgmt
        .call(
            protocol_amqp::RECEIVE_BY_SEQUENCE_NUMBER_OPERATION,
            None,
            amqp_map([
                (
                    "sequence-numbers",
                    Value::Array(Array::from(vec![Value::Long(d2_seq)])),
                ),
                ("receiver-settle-mode", Value::Uint(0)),
            ]),
        )
        .await?;
    assert_eq!(oversized_def_status, 403);
    assert_eq!(
        error_condition_of(&oversized_def_msg),
        Some(protocol_amqp::MESSAGE_SIZE_EXCEEDED)
    );
    small_mgmt.close().await?;
    // Advance clock past lock expiry so the refused staged deferred lock returns to deferred.
    cluster.set_all_clocks(70_000);
    run_sweep_once(&handle).await?;
    assert!(
        peek_ids(&handle, "orders")
            .await?
            .contains(&String::from("b-2")),
        "oversized staged deferred ReceiveAndDelete must never delete the message"
    );

    let mut orders_mgmt =
        ManagementClient::attach(&mut session, "orders", "orders-mgmt", Some(8_192)).await?;
    let (def_peek_status, def_peek_resp) = orders_mgmt
        .call(
            protocol_amqp::RECEIVE_BY_SEQUENCE_NUMBER_OPERATION,
            None,
            amqp_map([
                (
                    "sequence-numbers",
                    Value::Array(Array::from(vec![Value::Long(d2_seq)])),
                ),
                ("receiver-settle-mode", Value::Uint(1)),
            ]),
        )
        .await?;
    assert_eq!(def_peek_status, 200);
    let def_entries = decode_response_messages(&def_peek_resp)?;
    assert_eq!(def_entries.len(), 1);
    assert_eq!(message_id_of(&def_entries[0].0).as_deref(), Some("b-2"));
    let def_token = def_entries[0]
        .1
        .clone()
        .expect("PeekLock deferred receive carries a lock token");
    let (def_abandon_status, _) = orders_mgmt
        .call(
            protocol_amqp::UPDATE_DISPOSITION_OPERATION,
            None,
            amqp_map([
                (
                    protocol_amqp::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(def_token)])),
                ),
                ("disposition-status", Value::String("abandoned".into())),
            ]),
        )
        .await?;
    assert_eq!(def_abandon_status, 200);

    // Bounded deferred ReceiveAndDelete succeeds via staged ReceiveDeferred(PeekLock) + Complete.
    let (def_del_status, def_del_resp) = orders_mgmt
        .call(
            protocol_amqp::RECEIVE_BY_SEQUENCE_NUMBER_OPERATION,
            None,
            amqp_map([
                (
                    "sequence-numbers",
                    Value::Array(Array::from(vec![Value::Long(d2_seq)])),
                ),
                ("receiver-settle-mode", Value::Uint(0)),
            ]),
        )
        .await?;
    assert_eq!(def_del_status, 200);
    let def_del_entries = decode_response_messages(&def_del_resp)?;
    assert_eq!(def_del_entries.len(), 1);
    assert_eq!(message_id_of(&def_del_entries[0].0).as_deref(), Some("b-2"));
    assert!(def_del_entries[0].1.is_none());
    orders_mgmt.close().await?;

    // 5. Direct unstaged ReceiveAndDelete blocked by PrimaryError::UnstagedReceiveDelete.
    let orders_binding = handle
        .bind_entity(ns.clone(), EntityPath::new("orders")?)
        .await?;
    assert_eq!(
        handle
            .submit_bound(
                orders_binding.clone(),
                CommandKind::Receive {
                    mode: ReceiveMode::ReceiveAndDelete,
                    lock_duration_millis: None,
                    session: None,
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::UnstagedReceiveDelete
        )))
    );
    assert_eq!(
        handle
            .submit_bound(
                orders_binding,
                CommandKind::ReceiveDeferred {
                    sequences: vec![SequenceNumber::new(1)],
                    mode: ReceiveMode::ReceiveAndDelete,
                    lock_duration_millis: None,
                    session: None,
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::UnstagedReceiveDelete
        )))
    );

    // Raw AMQP pre-settled link with absent max-message-size detaches with UnstagedReceiveDelete.
    let mut raw_direct = RawAmqpPeer::connect(amqp.address, "raw-direct-delete").await?;
    raw_direct
        .attach_receiver(
            "raw-direct",
            "orders",
            SenderSettleMode::Settled,
            ReceiverSettleMode::First,
            None,
        )
        .await?;
    raw_direct.grant_one_credit().await?;
    let (Performative::Detach(detach), _) = raw_direct.read(0).await? else {
        return Err("unstaged pre-settled receive must detach".into());
    };
    assert!(
        detach
            .error
            .and_then(|e| e.description)
            .is_some_and(|d| d.contains("requires a staged peek-lock"))
    );
    assert_eq!(
        peek_ids(&handle, "orders").await?,
        ["b-3"],
        "direct unstaged refusal must leave b-3 untouched"
    );
    drop(raw_direct);

    // Oversized staged pre-settled link refuses with MESSAGE_SIZE_EXCEEDED without deleting.
    assert!(matches!(
        order_sender
            .send(make_message("b-large", &[b'z'; 400], None, None, &[], None))
            .await?,
        Outcome::Accepted(_)
    ));
    let mut tiny_rx = Receiver::builder()
        .name("tiny-staged")
        .source("orders")
        .sender_settle_mode(SenderSettleMode::Settled)
        .max_message_size(Some(64))
        .attach(&mut session)
        .await?;
    assert!(timeout(WAIT, tiny_rx.recv()).await?.is_err());
    assert_eq!(
        tiny_rx
            .detach_error()
            .as_ref()
            .map(|e| e.condition.as_symbol()),
        Some(Symbol::from(protocol_amqp::MESSAGE_SIZE_EXCEEDED))
    );
    cluster.set_all_clocks(140_000);
    run_sweep_once(&handle).await?;
    assert_eq!(
        peek_ids(&handle, "orders").await?,
        ["b-3", "b-large"],
        "oversized staged pre-settled link must not delete b-3"
    );

    // Stale staged Complete refusal leaves b-3 undeleted.
    fault_broker.arm_rejection(
        FaultTarget::Complete,
        BrokerRejection::Refused(BrokerError::StaleEntityBinding),
    );
    let mut stale_staged_rx = Receiver::builder()
        .name("stale-staged")
        .source("orders")
        .sender_settle_mode(SenderSettleMode::Settled)
        .max_message_size(Some(4_096))
        .attach(&mut session)
        .await?;
    assert!(timeout(WAIT, stale_staged_rx.recv()).await?.is_err());
    assert_eq!(
        stale_staged_rx
            .detach_error()
            .as_ref()
            .map(|e| e.condition.as_symbol()),
        Some(Symbol::from(protocol_amqp::NOT_FOUND))
    );
    cluster.set_all_clocks(210_000);
    run_sweep_once(&handle).await?;
    assert_eq!(
        peek_ids(&handle, "orders").await?,
        ["b-3", "b-large"],
        "stale staged Complete must not delete b-3"
    );

    // Bounded staged pre-settled receive succeeds on ordinary queue AND held session queue.
    let mut staged_rx = Receiver::builder()
        .name("bounded-staged")
        .source("orders")
        .sender_settle_mode(SenderSettleMode::Settled)
        .max_message_size(Some(4_096))
        .attach(&mut session)
        .await?;
    let s1 = timeout(WAIT, staged_rx.recv()).await??;
    assert_eq!(message_id_of(s1.message()).as_deref(), Some("b-3"));
    let s2 = timeout(WAIT, staged_rx.recv()).await??;
    assert_eq!(message_id_of(s2.message()).as_deref(), Some("b-large"));
    staged_rx.close().await?;
    assert!(peek_ids(&handle, "orders").await?.is_empty());

    assert!(matches!(
        session_sender
            .send(make_message(
                "sess-staged",
                b"session-payload",
                None,
                Some("cart-1"),
                &[],
                None,
            ))
            .await?,
        Outcome::Accepted(_)
    ));
    let mut sess_staged_rx = Receiver::builder()
        .name("sess-bounded-staged")
        .source(session_source("sessions", Some("cart-1")))
        .sender_settle_mode(SenderSettleMode::Settled)
        .max_message_size(Some(4_096))
        .attach(&mut session)
        .await?;
    let sd = timeout(WAIT, sess_staged_rx.recv()).await??;
    assert_eq!(message_id_of(sd.message()).as_deref(), Some("sess-staged"));
    assert_eq!(text_of(sd.message()), "session-payload");
    sess_staged_rx.close().await?;
    assert!(peek_ids(&handle, "sessions").await?.is_empty());
    assert_eq!(peek_ids(&handle, "sibling").await?, ["sibling-sentinel"]);

    order_sender.close().await?;
    topic_sender.close().await?;
    session_sender.close().await?;
    small_sender.close().await?;
    conn.close().await?;
    amqp.stop().await?;
    stop_broker(follower_broker).await;
    cluster.sync_living_followers_to(0).await;
    let store0 = cluster.store_path(0);
    let _dir = cluster.finish_and_keep_dir().await;

    // Verify persisted originals used bound V15/V13 staged session deletion and zero direct ReceiveAndDelete.
    let (proposals, _) = persisted_proposals(&store0)?;
    assert!(
        proposals.iter().any(|p| {
            matches!(p.authority(), DurableProposalAuthority::Bound(_))
                && matches!(
                    p.command().kind,
                    CommandKind::ReceiveUnderSessionLock {
                        deferred_sequences: None,
                        ..
                    }
                )
        }),
        "held-session acquisition must persist bound V15 ReceiveUnderSessionLock"
    );
    assert!(
        proposals.iter().any(|p| {
            matches!(p.authority(), DurableProposalAuthority::Bound(_))
                && matches!(
                    &p.command().kind,
                    CommandKind::SessionDelivery(sd)
                        if matches!(sd.operation(), CommandKind::Complete { .. })
                )
        }),
        "staged session pre-settled receive must persist bound V13 SessionDelivery(Complete)"
    );
    assert!(
        !proposals.iter().any(|p| matches!(
            p.command().kind,
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                ..
            } | CommandKind::ReceiveDeferred {
                mode: ReceiveMode::ReceiveAndDelete,
                ..
            }
        )),
        "replicated log must never contain direct unstaged ReceiveAndDelete"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settlement_management_sessions_peek_and_unknown_across_primary_change() -> TestResult {
    let mut cluster = ReplicatedCluster::start(1_000, 60).await;
    cluster.wait_for_leader(0).await;

    let ns = NamespaceName::new(NAMESPACE)?;
    // Ingress on voter 2 (slot 1), which survives when voter 1 (slot 0) retires.
    let broker = Broker::spawn_replicated(cluster.forward_router(1), Handle::current());
    let handle = broker.handle();

    for (name, config) in [
        (
            "orders",
            QueueConfig {
                lock_duration_millis: 30_000,
                max_delivery_count: 10,
                ..QueueConfig::default()
            },
        ),
        (
            "orders-mgmt",
            QueueConfig {
                lock_duration_millis: 30_000,
                max_delivery_count: 10,
                ..QueueConfig::default()
            },
        ),
        (
            "sessions",
            QueueConfig {
                requires_session: true,
                lock_duration_millis: SESSION_LOCK_MILLIS,
                ..QueueConfig::default()
            },
        ),
    ] {
        handle
            .submit(
                ns.clone(),
                EntityPath::new(name)?,
                CommandKind::CreateQueue { config },
            )
            .await?;
    }

    let fault_broker = FaultBroker::new(handle.clone());
    let amqp = RunningAmqp::start(fault_broker.clone()).await?;
    let mut conn = amqp.connect("box2-client").await?;
    let mut session = Session::begin(&mut conn).await?;
    let mut sender = Sender::attach(&mut session, "order-sender", "orders").await?;
    let mut mgmt_sender = Sender::attach(&mut session, "order-mgmt-sender", "orders-mgmt").await?;
    let mut sess_sender = Sender::attach(&mut session, "sess-sender", "sessions").await?;

    // Send 5 messages for on-link settlement on `orders` and 4 for management settlement on `orders-mgmt`.
    for id in [
        "link-accept",
        "link-release",
        "link-modify-abandon",
        "link-modify-defer",
        "link-reject",
    ] {
        assert!(matches!(
            sender
                .send(make_message(
                    id,
                    id.as_bytes(),
                    None,
                    None,
                    &[("origin", Value::String("before-failover".into()))],
                    None,
                ))
                .await?,
            Outcome::Accepted(_)
        ));
    }
    for id in [
        "mgmt-complete",
        "mgmt-abandon",
        "mgmt-defer",
        "mgmt-deadletter",
    ] {
        assert!(matches!(
            mgmt_sender
                .send(make_message(
                    id,
                    id.as_bytes(),
                    None,
                    None,
                    &[("origin", Value::String("before-failover".into()))],
                    None,
                ))
                .await?,
            Outcome::Accepted(_)
        ));
    }

    // Acquire all 5 on-link deliveries on link-rx and all 4 management deliveries on mgmt-rx BEFORE failover.
    let mut link_rx = Receiver::attach(&mut session, "on-link-rx", "orders").await?;
    let d_accept = timeout(WAIT, link_rx.recv()).await??;
    let d_release = timeout(WAIT, link_rx.recv()).await??;
    let d_mod_abandon = timeout(WAIT, link_rx.recv()).await??;
    let d_mod_defer = timeout(WAIT, link_rx.recv()).await??;
    let d_reject = timeout(WAIT, link_rx.recv()).await??;
    assert_eq!(
        message_id_of(d_accept.message()).as_deref(),
        Some("link-accept")
    );
    assert_eq!(
        message_id_of(d_reject.message()).as_deref(),
        Some("link-reject")
    );
    let defer_seq = sequence_of(d_mod_defer.message());

    let mut mgmt_rx = Receiver::attach(&mut session, "mgmt-rx", "orders-mgmt").await?;
    let m_complete = timeout(WAIT, mgmt_rx.recv()).await??;
    let m_abandon = timeout(WAIT, mgmt_rx.recv()).await??;
    let m_defer = timeout(WAIT, mgmt_rx.recv()).await??;
    let m_dlq = timeout(WAIT, mgmt_rx.recv()).await??;
    assert_eq!(
        message_id_of(m_complete.message()).as_deref(),
        Some("mgmt-complete")
    );
    let m_complete_token = lock_token_uuid(&m_complete);
    let m_abandon_token = lock_token_uuid(&m_abandon);
    let m_defer_token = lock_token_uuid(&m_defer);
    let m_defer_seq = sequence_of(m_defer.message());
    let m_dlq_token = lock_token_uuid(&m_dlq);

    // Seed session messages and acquire named session BEFORE failover.
    for (id, sid) in [
        ("named-1", "sess-named"),
        ("next-1", "sess-next"),
        ("exp-1", "sess-expire"),
    ] {
        assert!(matches!(
            sess_sender
                .send(make_message(id, id.as_bytes(), None, Some(sid), &[], None))
                .await?,
            Outcome::Accepted(_)
        ));
    }
    let mut named_rx = Receiver::builder()
        .name("named-sess-link")
        .source(session_source("sessions", Some("sess-named")))
        .attach(&mut session)
        .await?;
    let named_delivery = timeout(WAIT, named_rx.recv()).await??;
    assert_eq!(
        message_id_of(named_delivery.message()).as_deref(),
        Some("named-1")
    );

    let mut expire_rx = Receiver::builder()
        .name("expire-sess-link")
        .source(session_source("sessions", Some("sess-expire")))
        .attach(&mut session)
        .await?;
    let _expire_delivery = timeout(WAIT, expire_rx.recv()).await??;

    // Trigger REAL primary failover while all links, bindings, locks, and session holds remain open.
    cluster.set_all_clocks(10_000);
    let new_leader = cluster.failover_from(0).await;
    assert!(new_leader == 1 || new_leader == 2);

    // 1. Exercise all on-link settlement outcomes across the primary change on the SAME link.
    link_rx.accept(&d_accept).await?;
    link_rx.release(&d_release).await?;
    let mut abandon_patch = Fields::new();
    abandon_patch.insert(Symbol::from("patched-by"), Value::String("on-link".into()));
    link_rx
        .modify(
            &d_mod_abandon,
            Modified {
                delivery_failed: Some(true),
                undeliverable_here: Some(false),
                message_annotations: Some(abandon_patch),
            },
        )
        .await?;
    let mut defer_patch = Fields::new();
    defer_patch.insert(
        Symbol::from("defer-note"),
        Value::String("link-deferred".into()),
    );
    link_rx
        .modify(
            &d_mod_defer,
            Modified {
                undeliverable_here: Some(true),
                message_annotations: Some(defer_patch),
                ..Modified::default()
            },
        )
        .await?;
    let mut dlq_info = Fields::new();
    dlq_info.insert(
        Symbol::from(protocol_amqp::DEAD_LETTER_REASON_PROPERTY),
        Value::String("BadInput".into()),
    );
    dlq_info.insert(
        Symbol::from(protocol_amqp::DEAD_LETTER_DESCRIPTION_PROPERTY),
        Value::String("rejected on link after failover".into()),
    );
    dlq_info.insert(Symbol::from("dlq-tag"), Value::String("link-dlq".into()));
    link_rx
        .reject(
            &d_reject,
            Some(WireError::new(
                ErrorCondition::Custom(Symbol::from("com.microsoft:dead-letter")),
                "rejected on link after failover",
                Some(dlq_info),
            )),
        )
        .await?;

    // Receive the two redeliveries (`link-release` and `link-modify-abandon`) and accept them.
    let mut redelivered = Vec::new();
    for _ in 0..2 {
        let d = timeout(WAIT, link_rx.recv()).await??;
        let id = message_id_of(d.message()).unwrap();
        if id == "link-release" {
            assert_eq!(d.message().header.as_ref().unwrap().delivery_count, 1);
        } else if id == "link-modify-abandon" {
            assert_eq!(
                app_prop(d.message(), "patched-by"),
                Some(&Value::String("on-link".into()))
            );
        }
        link_rx.accept(&d).await?;
        redelivered.push(id);
    }
    redelivered.sort();
    assert_eq!(redelivered, ["link-modify-abandon", "link-release"]);

    // 2. Separately exercise management lock renewal and update-disposition across failover.
    let mut orders_mgmt =
        ManagementClient::attach(&mut session, "orders", "orders-mgmt", Some(8_192)).await?;
    let mut mgmt_q_client =
        ManagementClient::attach(&mut session, "orders-mgmt", "orders-mgmt-q", Some(8_192)).await?;
    let (renew_status, renew_resp) = mgmt_q_client
        .call(
            protocol_amqp::RENEW_LOCK_OPERATION,
            Some("mgmt-rx"),
            amqp_map([(
                protocol_amqp::LOCK_TOKENS,
                Value::Array(Array::from(vec![Value::Uuid(m_complete_token.clone())])),
            )]),
        )
        .await?;
    assert_eq!(renew_status, 200);
    let Body::Value(Value::Map(renew_body)) = &renew_resp.body else {
        panic!("expected map response from renew-lock");
    };
    let Some(Value::Array(expirations)) =
        renew_body.get(&Value::String(protocol_amqp::EXPIRATIONS.into()))
    else {
        panic!("missing expirations array");
    };
    assert!(matches!(
        expirations.as_slice(),
        [Value::Timestamp(ts)] if ts.milliseconds() == 40_000
    ));

    let (comp_status, _) = mgmt_q_client
        .call(
            protocol_amqp::UPDATE_DISPOSITION_OPERATION,
            Some("mgmt-rx"),
            amqp_map([
                (
                    protocol_amqp::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(m_complete_token)])),
                ),
                ("disposition-status", Value::String("completed".into())),
            ]),
        )
        .await?;
    assert_eq!(comp_status, 200);

    let (aban_status, _) = mgmt_q_client
        .call(
            protocol_amqp::UPDATE_DISPOSITION_OPERATION,
            Some("mgmt-rx"),
            amqp_map([
                (
                    protocol_amqp::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(m_abandon_token)])),
                ),
                ("disposition-status", Value::String("abandoned".into())),
                (
                    "properties-to-modify",
                    Value::Map(amqp_map([(
                        "mgmt-patch",
                        Value::String("abandoned".into()),
                    )])),
                ),
            ]),
        )
        .await?;
    assert_eq!(aban_status, 200);

    let (def_status, _) = mgmt_q_client
        .call(
            protocol_amqp::UPDATE_DISPOSITION_OPERATION,
            Some("mgmt-rx"),
            amqp_map([
                (
                    protocol_amqp::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(m_defer_token)])),
                ),
                ("disposition-status", Value::String("defered".into())),
                (
                    "properties-to-modify",
                    Value::Map(amqp_map([("mgmt-defer", Value::String("yes".into()))])),
                ),
            ]),
        )
        .await?;
    assert_eq!(def_status, 200);

    let (susp_status, _) = mgmt_q_client
        .call(
            protocol_amqp::UPDATE_DISPOSITION_OPERATION,
            Some("mgmt-rx"),
            amqp_map([
                (
                    protocol_amqp::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(m_dlq_token)])),
                ),
                ("disposition-status", Value::String("suspended".into())),
                ("deadletter-reason", Value::String("MgmtSuspend".into())),
                (
                    "deadletter-description",
                    Value::String("suspended via management after failover".into()),
                ),
                (
                    "properties-to-modify",
                    Value::Map(amqp_map([("mgmt-dlq", Value::String("marked".into()))])),
                ),
            ]),
        )
        .await?;
    assert_eq!(susp_status, 200);

    // Verify management-abandoned message carries its patch and settle it.
    let m_redeliv = timeout(WAIT, mgmt_rx.recv()).await??;
    assert_eq!(
        message_id_of(m_redeliv.message()).as_deref(),
        Some("mgmt-abandon")
    );
    assert_eq!(
        app_prop(m_redeliv.message(), "mgmt-patch"),
        Some(&Value::String("abandoned".into()))
    );
    mgmt_rx.accept(&m_redeliv).await?;
    link_rx.close().await?;
    mgmt_rx.close().await?;

    // Verify both deferred messages (on-link on `orders`, management on `orders-mgmt`) kept patches.
    let (link_def_status, link_def_resp) = orders_mgmt
        .call(
            protocol_amqp::RECEIVE_BY_SEQUENCE_NUMBER_OPERATION,
            None,
            amqp_map([
                (
                    "sequence-numbers",
                    Value::Array(Array::from(vec![Value::Long(defer_seq)])),
                ),
                ("receiver-settle-mode", Value::Uint(0)),
            ]),
        )
        .await?;
    assert_eq!(link_def_status, 200);
    let link_def = decode_response_messages(&link_def_resp)?;
    assert_eq!(link_def.len(), 1);
    assert_eq!(
        app_prop(&link_def[0].0, "defer-note"),
        Some(&Value::String("link-deferred".into()))
    );

    let (mgmt_def_status, mgmt_def_resp) = mgmt_q_client
        .call(
            protocol_amqp::RECEIVE_BY_SEQUENCE_NUMBER_OPERATION,
            None,
            amqp_map([
                (
                    "sequence-numbers",
                    Value::Array(Array::from(vec![Value::Long(m_defer_seq)])),
                ),
                ("receiver-settle-mode", Value::Uint(0)),
            ]),
        )
        .await?;
    assert_eq!(mgmt_def_status, 200);
    let mgmt_def = decode_response_messages(&mgmt_def_resp)?;
    assert_eq!(mgmt_def.len(), 1);
    assert_eq!(
        app_prop(&mgmt_def[0].0, "mgmt-defer"),
        Some(&Value::String("yes".into()))
    );
    mgmt_q_client.close().await?;
    mgmt_sender.close().await?;

    // Verify both dead-lettered messages on their respective DLQ shadows.
    let mut dlq_rx = Receiver::attach(&mut session, "dlq-rx", "orders/$deadletterqueue").await?;
    let dlq1 = timeout(WAIT, dlq_rx.recv()).await??;
    assert_eq!(
        app_prop(dlq1.message(), protocol_amqp::DEAD_LETTER_REASON_PROPERTY),
        Some(&Value::String("BadInput".into()))
    );
    assert_eq!(
        app_prop(dlq1.message(), "dlq-tag"),
        Some(&Value::String("link-dlq".into()))
    );
    dlq_rx.accept(&dlq1).await?;
    dlq_rx.close().await?;

    let mut mgmt_dlq_rx =
        Receiver::attach(&mut session, "mgmt-dlq-rx", "orders-mgmt/$deadletterqueue").await?;
    let dlq2 = timeout(WAIT, mgmt_dlq_rx.recv()).await??;
    assert_eq!(
        app_prop(dlq2.message(), protocol_amqp::DEAD_LETTER_REASON_PROPERTY),
        Some(&Value::String("MgmtSuspend".into()))
    );
    assert_eq!(
        app_prop(dlq2.message(), "mgmt-dlq"),
        Some(&Value::String("marked".into()))
    );
    mgmt_dlq_rx.accept(&dlq2).await?;
    mgmt_dlq_rx.close().await?;

    // 3. Pre-failover session lifecycle across the primary change: renew without changing token,
    //    state R/W, complete, clean release, re-accept with a fresh token, and next-available accept.
    let mut sess_mgmt =
        ManagementClient::attach(&mut session, "sessions", "sess-mgmt", Some(8_192)).await?;
    let (renew_sess_status, renew_sess_resp) = sess_mgmt
        .call(
            protocol_amqp::RENEW_SESSION_LOCK_OPERATION,
            Some("named-sess-link"),
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-named".into()),
            )]),
        )
        .await?;
    assert_eq!(renew_sess_status, 200);
    let Body::Value(Value::Map(renew_sess_map)) = &renew_sess_resp.body else {
        panic!("expected map from renew-session-lock");
    };
    assert!(matches!(
        renew_sess_map.get(&Value::String(protocol_amqp::EXPIRATION.into())),
        Some(Value::Timestamp(ts)) if ts.milliseconds() == i64::try_from(10_000 + SESSION_LOCK_MILLIS).unwrap()
    ));

    let (set_state_status, _) = sess_mgmt
        .call(
            protocol_amqp::SET_SESSION_STATE_OPERATION,
            Some("named-sess-link"),
            amqp_map([
                (
                    protocol_amqp::SESSION_ID,
                    Value::String("sess-named".into()),
                ),
                (
                    protocol_amqp::SESSION_STATE,
                    Value::Binary(b"state-v1".to_vec().into()),
                ),
            ]),
        )
        .await?;
    assert_eq!(set_state_status, 200);

    let (get_state_status, get_state_resp) = sess_mgmt
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            Some("named-sess-link"),
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-named".into()),
            )]),
        )
        .await?;
    assert_eq!(get_state_status, 200);
    let Body::Value(Value::Map(state_map)) = &get_state_resp.body else {
        panic!("expected map from get-session-state");
    };
    assert_eq!(
        state_map.get(&Value::String(protocol_amqp::SESSION_STATE.into())),
        Some(&Value::Binary(b"state-v1".to_vec().into()))
    );

    named_rx.accept(&named_delivery).await?;
    // Clean release on detach allows immediate re-accept with a new grant token and preserved state.
    named_rx.close().await?;

    let mut conn_b = amqp.connect("box2-replacement").await?;
    let mut session_b = Session::begin(&mut conn_b).await?;
    let mut sess_mgmt_b =
        ManagementClient::attach(&mut session_b, "sessions", "sess-mgmt-b", Some(8_192)).await?;

    let reaccepted_rx = Receiver::builder()
        .name("reaccepted-sess-link")
        .source(session_source("sessions", Some("sess-named")))
        .attach(&mut session_b)
        .await?;
    let (re_state_status, re_state_resp) = sess_mgmt_b
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            Some("reaccepted-sess-link"),
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-named".into()),
            )]),
        )
        .await?;
    assert_eq!(re_state_status, 200);
    let Body::Value(Value::Map(re_state_map)) = &re_state_resp.body else {
        panic!("expected map from re-accepted get-session-state");
    };
    assert_eq!(
        re_state_map.get(&Value::String(protocol_amqp::SESSION_STATE.into())),
        Some(&Value::Binary(b"state-v1".to_vec().into()))
    );

    // Next-available session accept (`SESSION_FILTER: Value::Null`) selects `sess-next`.
    let mut next_rx = Receiver::builder()
        .name("next-avail-link")
        .source(session_source("sessions", None))
        .attach(&mut session)
        .await?;
    assert_eq!(granted_session_id(&next_rx).as_deref(), Some("sess-next"));
    let next_delivery = timeout(WAIT, next_rx.recv()).await??;
    assert_eq!(
        message_id_of(next_delivery.message()).as_deref(),
        Some("next-1")
    );
    next_rx.accept(&next_delivery).await?;
    next_rx.close().await?;

    // 4. Separate wire confirmation from applied owner result (`ReceiverSettleMode::Second`)
    //    AND expire/replace `sess-expire` at t=50_000.
    for id in ["second-ok", "second-expired", "second-unknown"] {
        assert!(matches!(
            sender
                .send(make_message(id, id.as_bytes(), None, None, &[], None))
                .await?,
            Outcome::Accepted(_)
        ));
    }
    let mut raw_second = RawAmqpPeer::connect(amqp.address, "raw-second-peer").await?;
    raw_second
        .attach_receiver(
            "second-link",
            "orders",
            SenderSettleMode::Unsettled,
            ReceiverSettleMode::Second,
            Some(65_536),
        )
        .await?;
    let (id_ok, msg_ok) = raw_second.recv_transfer().await?;
    assert_eq!(message_id_of(&msg_ok).as_deref(), Some("second-ok"));
    assert_eq!(
        raw_second
            .send_unsettled_accept_and_read_confirmation(id_ok)
            .await?,
        DeliveryState::Accepted(Accepted)
    );

    // Expire `second-expired` (acquired at t=10_000, expires 40_000) and `sess-expire` (from t=1_000).
    let (id_exp, msg_exp) = raw_second.recv_transfer().await?;
    assert_eq!(message_id_of(&msg_exp).as_deref(), Some("second-expired"));
    cluster.set_all_clocks(50_000);
    run_sweep_once(&handle).await?;
    let exp_conf = raw_second
        .send_unsettled_accept_and_read_confirmation(id_exp)
        .await?;
    assert!(
        matches!(
            &exp_conf,
            DeliveryState::Rejected(rejected)
                if rejected
                    .error
                    .as_ref()
                    .is_some_and(|e| e.condition.as_symbol() == Symbol::from(protocol_amqp::MESSAGE_LOCK_LOST))
        ),
        "expired lock must confirm with MESSAGE_LOCK_LOST: {exp_conf:?}"
    );

    // On-link Complete hitting Unknown confirms Rejected(INTERNAL_ERROR) with ZERO resubmission.
    let (id_unk, _) = raw_second.recv_transfer().await?;
    let complete_before = fault_broker.attempts(FaultTarget::Complete);
    fault_broker.arm_rejection(
        FaultTarget::Complete,
        BrokerRejection::MutationOutcomeUnknown,
    );
    let unk_conf = raw_second
        .send_unsettled_accept_and_read_confirmation(id_unk)
        .await?;
    assert!(
        matches!(
            &unk_conf,
            DeliveryState::Rejected(rejected)
                if rejected
                    .error
                    .as_ref()
                    .is_some_and(|e| e.condition.as_symbol() == Symbol::from(protocol_amqp::INTERNAL_ERROR))
        ),
        "unknown settlement outcome must report INTERNAL_ERROR: {unk_conf:?}"
    );
    assert_eq!(
        fault_broker.attempts(FaultTarget::Complete) - complete_before,
        1,
        "unknown settlement must not resubmit"
    );
    raw_second.close().await?;

    // Replacement receiver accepts expired `sess-expire`; old hold is rejected with 410 SESSION_LOCK_LOST
    // while replacement stays intact.
    let mut replacement_rx = Receiver::builder()
        .name("replacement-sess-link")
        .source(session_source("sessions", Some("sess-expire")))
        .attach(&mut session_b)
        .await?;
    for (op, body) in [
        (
            protocol_amqp::RENEW_SESSION_LOCK_OPERATION,
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-expire".into()),
            )]),
        ),
        (
            protocol_amqp::SET_SESSION_STATE_OPERATION,
            amqp_map([
                (
                    protocol_amqp::SESSION_ID,
                    Value::String("sess-expire".into()),
                ),
                (
                    protocol_amqp::SESSION_STATE,
                    Value::Binary(b"stale".to_vec().into()),
                ),
            ]),
        ),
        (
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-expire".into()),
            )]),
        ),
    ] {
        let (status, reply) = sess_mgmt.call(op, Some("expire-sess-link"), body).await?;
        assert_eq!(status, 410, "expired hold must be rejected on {op}");
        assert_eq!(
            error_condition_of(&reply),
            Some(protocol_amqp::SESSION_LOCK_LOST)
        );
    }
    let _ = expire_rx.close().await;

    // Replacement grant remains intact: writes/reads state and settles `exp-1`.
    let (repl_set, _) = sess_mgmt_b
        .call(
            protocol_amqp::SET_SESSION_STATE_OPERATION,
            Some("replacement-sess-link"),
            amqp_map([
                (
                    protocol_amqp::SESSION_ID,
                    Value::String("sess-expire".into()),
                ),
                (
                    protocol_amqp::SESSION_STATE,
                    Value::Binary(b"replacement-live".to_vec().into()),
                ),
            ]),
        )
        .await?;
    assert_eq!(repl_set, 200);
    let repl_msg = timeout(WAIT, replacement_rx.recv()).await??;
    assert_eq!(message_id_of(repl_msg.message()).as_deref(), Some("exp-1"));
    replacement_rx.accept(&repl_msg).await?;
    replacement_rx.close().await?;

    // Re-accept `sess-named` on `session_b` if `reaccepted_rx` expired during the t=50_000 sweep.
    let _ = reaccepted_rx.close().await;
    let live_sess_rx = Receiver::builder()
        .name("live-sess-link")
        .source(session_source("sessions", Some("sess-named")))
        .attach(&mut session_b)
        .await?;

    // 5. Peek and GetSessionState bounds, reply-limit prefix truncation, held-session checks,
    //    and Unknown preservation without retries.
    let (bad_from, _) = orders_mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(-1)),
                ("message-count", Value::Int(5)),
            ]),
        )
        .await?;
    assert_eq!(bad_from, 400);
    let (bad_count, _) = orders_mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(0)),
                ("message-count", Value::Int(0)),
            ]),
        )
        .await?;
    assert_eq!(bad_count, 400);

    // Reply-limit prefix truncation (750 bytes fits 1 of 2 300-byte messages) and 403 MESSAGE_SIZE_EXCEEDED.
    for id in ["peek-1", "peek-2"] {
        assert!(matches!(
            sender
                .send(make_message(id, &[b'p'; 300], None, None, &[], None))
                .await?,
            Outcome::Accepted(_)
        ));
    }
    let (full_peek_status, full_peek_resp) = orders_mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(0)),
                ("message-count", Value::Int(16)),
            ]),
        )
        .await?;
    assert_eq!(full_peek_status, 200);
    let full_peek = decode_response_messages(&full_peek_resp)?;
    let peek1_seq = full_peek
        .iter()
        .find(|(m, _)| message_id_of(m).as_deref() == Some("peek-1"))
        .map(|(m, _)| sequence_of(m))
        .expect("peek-1 present in orders");

    let mut prefix_peek =
        ManagementClient::attach(&mut session, "orders", "orders-prefix-peek", Some(750)).await?;
    let (prefix_status, prefix_resp) = prefix_peek
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(peek1_seq)),
                ("message-count", Value::Int(10)),
            ]),
        )
        .await?;
    assert_eq!(prefix_status, 200);
    let prefix_msgs = decode_response_messages(&prefix_resp)?;
    assert_eq!(
        prefix_msgs.len(),
        1,
        "reply-bounded Peek must return the longest fitting prefix"
    );
    assert_eq!(message_id_of(&prefix_msgs[0].0).as_deref(), Some("peek-1"));
    prefix_peek.close().await?;

    let mut tiny_peek =
        ManagementClient::attach(&mut session, "orders", "orders-tiny-peek", Some(380)).await?;
    let (tiny_peek_status, tiny_peek_resp) = tiny_peek
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(peek1_seq)),
                ("message-count", Value::Int(10)),
            ]),
        )
        .await?;
    assert_eq!(tiny_peek_status, 403);
    assert_eq!(
        error_condition_of(&tiny_peek_resp),
        Some(protocol_amqp::MESSAGE_SIZE_EXCEEDED)
    );
    tiny_peek.close().await?;

    // Missing associated link name -> 400; unheld associated link -> 410 SESSION_LOCK_LOST.
    let (missing_link_peek, _) = sess_mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(0)),
                ("message-count", Value::Int(5)),
                (protocol_amqp::SESSION_ID, Value::String("not-held".into())),
            ]),
        )
        .await?;
    assert_eq!(missing_link_peek, 400);
    let (unheld_peek_status, unheld_peek_resp) = sess_mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            Some("unheld-link"),
            amqp_map([
                ("from-sequence-number", Value::Long(0)),
                ("message-count", Value::Int(5)),
                (protocol_amqp::SESSION_ID, Value::String("not-held".into())),
            ]),
        )
        .await?;
    assert_eq!(unheld_peek_status, 410);
    assert_eq!(
        error_condition_of(&unheld_peek_resp),
        Some(protocol_amqp::SESSION_LOCK_LOST)
    );
    let (missing_link_state, _) = sess_mgmt
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            None,
            amqp_map([(protocol_amqp::SESSION_ID, Value::String("not-held".into()))]),
        )
        .await?;
    assert_eq!(missing_link_state, 400);
    let (unheld_state_status, unheld_state_resp) = sess_mgmt
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            Some("unheld-link"),
            amqp_map([(protocol_amqp::SESSION_ID, Value::String("not-held".into()))]),
        )
        .await?;
    assert_eq!(unheld_state_status, 410);
    assert_eq!(
        error_condition_of(&unheld_state_resp),
        Some(protocol_amqp::SESSION_LOCK_LOST)
    );

    // Preserving Unknown with ZERO reacquisition/resubmission across AcceptSession, RenewSessionLock,
    // Peek, and GetSessionState.
    let accept_before = fault_broker.attempts(FaultTarget::AcceptSession);
    fault_broker.arm_rejection(
        FaultTarget::AcceptSession,
        BrokerRejection::MutationOutcomeUnknown,
    );
    let mut unk_accept = Receiver::builder()
        .name("unk-accept-link")
        .source(session_source("sessions", Some("sess-unk")))
        .attach(&mut session)
        .await?;
    assert!(matches!(
        timeout(WAIT, unk_accept.recv()).await?,
        Err(amqp::EngineError::RemoteDetached)
    ));
    assert_eq!(
        unk_accept
            .detach_error()
            .as_ref()
            .map(|e| e.condition.as_symbol()),
        Some(Symbol::from(protocol_amqp::INTERNAL_ERROR))
    );
    assert_eq!(
        fault_broker.attempts(FaultTarget::AcceptSession) - accept_before,
        1,
        "unknown AcceptSession must not reacquire"
    );

    let renew_before = fault_broker.attempts(FaultTarget::RenewSessionLock);
    fault_broker.arm_rejection(
        FaultTarget::RenewSessionLock,
        BrokerRejection::MutationOutcomeUnknown,
    );
    let (unk_renew_status, unk_renew_resp) = sess_mgmt_b
        .call(
            protocol_amqp::RENEW_SESSION_LOCK_OPERATION,
            Some("live-sess-link"),
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-named".into()),
            )]),
        )
        .await?;
    assert_eq!(unk_renew_status, 500);
    assert_eq!(
        error_condition_of(&unk_renew_resp),
        Some(protocol_amqp::INTERNAL_ERROR)
    );
    assert_eq!(
        fault_broker.attempts(FaultTarget::RenewSessionLock) - renew_before,
        1,
        "unknown RenewSessionLock must not resubmit"
    );

    let peek_before = fault_broker.attempts(FaultTarget::Peek);
    fault_broker.arm_rejection(FaultTarget::Peek, BrokerRejection::MutationOutcomeUnknown);
    let (unk_peek_status, unk_peek_resp) = orders_mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            None,
            amqp_map([
                ("from-sequence-number", Value::Long(0)),
                ("message-count", Value::Int(5)),
            ]),
        )
        .await?;
    assert_eq!(unk_peek_status, 500);
    assert_eq!(
        error_condition_of(&unk_peek_resp),
        Some(protocol_amqp::INTERNAL_ERROR)
    );
    assert_eq!(
        fault_broker.attempts(FaultTarget::Peek) - peek_before,
        1,
        "unknown Peek must not resubmit"
    );

    let state_before = fault_broker.attempts(FaultTarget::GetSessionState);
    fault_broker.arm_rejection(
        FaultTarget::GetSessionState,
        BrokerRejection::MutationOutcomeUnknown,
    );
    let (unk_state_status, unk_state_resp) = sess_mgmt_b
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            Some("live-sess-link"),
            amqp_map([(
                protocol_amqp::SESSION_ID,
                Value::String("sess-named".into()),
            )]),
        )
        .await?;
    assert_eq!(unk_state_status, 500);
    assert_eq!(
        error_condition_of(&unk_state_resp),
        Some(protocol_amqp::INTERNAL_ERROR)
    );
    assert_eq!(
        fault_broker.attempts(FaultTarget::GetSessionState) - state_before,
        1,
        "unknown GetSessionState must not resubmit"
    );

    live_sess_rx.close().await?;
    sess_mgmt.close().await?;
    sess_mgmt_b.close().await?;
    orders_mgmt.close().await?;
    sender.close().await?;
    sess_sender.close().await?;
    conn.close().await?;
    conn_b.close().await?;
    amqp.stop().await?;
    stop_broker(broker).await;
    cluster.sync_living_followers_to(new_leader).await;
    let store_leader = cluster.store_path(new_leader);
    let _dir = cluster.finish_and_keep_dir().await;

    // Verify persisted originals confirm bound session renewal kept the exact pre-failover token,
    // while re-accept after clean release obtained a distinct token.
    let (proposals, _) = persisted_proposals(&store_leader)?;
    let renewed_hold = proposals
        .iter()
        .find_map(|p| match (p.authority(), &p.command().kind) {
            (DurableProposalAuthority::Bound(_), CommandKind::RenewSessionLock { session, .. })
                if session.session_id.as_str() == "sess-named" =>
            {
                Some(session.clone())
            }
            _ => None,
        });
    let renewed_hold = renewed_hold.expect("persisted bound RenewSessionLock for sess-named");
    let state_tokens: Vec<LockToken> = proposals
        .iter()
        .filter_map(|p| match (p.authority(), &p.command().kind) {
            (DurableProposalAuthority::Bound(_), CommandKind::GetSessionState { session })
                if session.session_id.as_str() == "sess-named" =>
            {
                Some(session.token)
            }
            _ => None,
        })
        .collect();
    assert!(
        state_tokens.contains(&renewed_hold.token),
        "GetSessionState after pre-failover renewal must carry the unchanged session token"
    );
    assert!(
        state_tokens.iter().any(|t| *t != renewed_hold.token),
        "re-accept after clean release must obtain a distinct session token"
    );
    Ok(())
}

#[cfg(feature = "local-partition-test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timer_observation_never_replays_a_lost_activation_or_clears_it_on_wrap() -> TestResult {
    use server::observability::{Check, Observer, TimerFamily, TimerProblem};
    // Use the serving driver's actual tick budget, not the accelerated
    // election fixture's 3 ms diagnostic slice, for the full backlog.
    let cluster =
        ReplicatedCluster::with_tick(1_000, 300, DriverOptions::default().tick_interval).await;
    cluster.wait_for_leader(0).await;
    let router = cluster.forward_router(1);
    let broker = Broker::spawn_replicated(router.clone(), Handle::current());
    let observer = Observer::local(
        router,
        server::ShutdownTrigger::default(),
        Duration::from_secs(30),
    );
    let handle = observer.timer_handle(broker.handle());
    let ns = NamespaceName::new(NAMESPACE)?;
    let queue = EntityPath::new("scheduled")?;
    handle
        .submit(
            ns.clone(),
            queue.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await?;
    let total = 2 * TIMER_SCAN_LIMIT + 1;
    for start in (0..total).step_by(32) {
        let messages = (start..(start + 32).min(total))
            .map(|id| MessageInput {
                message_id: format!("timer-{id}"),
                body: vec![1],
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
                envelope: None,
            })
            .collect();
        handle
            .submit(
                ns.clone(),
                queue.clone(),
                CommandKind::SendBatch { messages },
            )
            .await?;
    }
    cluster.set_all_clocks(3_000);
    let view = observer.view();
    // Drive the real supervisor between cycles. An overlapping probe can
    // legitimately lose admission to a caller's pending ReadIndex; such a
    // loss must invalidate a traversal, not be mistaken for a clean wrap.
    let mut supervisor = std::pin::pin!(observer.run());
    let activation = TimerFamily::QueueActivation as usize;
    tokio::select! {
        never = &mut supervisor => match never {},
        () = wait_for("known scheduled frontier", || {
            view.snapshot().families[activation].oldest_due_age == Some(Duration::from_secs(1))
        }) => {}
    }
    let count = &cluster.mutation_forward_count[1];
    let before = count();
    (cluster.lose_mutation_reply[0])();
    let cycle = || {
        let handle = handle.clone();
        tokio::task::spawn_blocking(move || {
            let worker = TimerWorker::with_bounds(&handle, 1, 1, 1);
            [worker.sweep_once().unwrap(), worker.sweep_once().unwrap()]
        })
    };
    let [first, tail] = cycle().await?;
    assert_eq!((first.commands_failed, tail.commands_failed), (1, 0));
    assert_eq!(first.scheduled_activated + tail.scheduled_activated, 0);
    assert_ne!(view.snapshot().authority, Check::Ready);
    tokio::select! {
        never = &mut supervisor => match never {},
        () = wait_for("authority restored after lost timer reply", || {
            view.snapshot().caught_up == Check::Ready
        }) => {}
    }
    assert_eq!(
        view.snapshot().families[activation].problem,
        Some(TimerProblem::Ambiguous)
    );
    // One activation and four independent checks on each of queue and DLQ.
    assert_eq!(count() - before, 9);
    let [busy, wrap] = cycle().await?;
    assert_eq!(busy.scheduled_activated as usize, TIMER_SCAN_LIMIT);
    assert!(busy.work_remaining && wrap.work_remaining);
    let busy_index = cluster.replicas[0].driver_status().observed_last;
    tokio::select! {
        never = &mut supervisor => match never {},
        () = wait_for("saturated page still has an outstanding row", || {
            let s = view.snapshot();
            s.barrier.is_some_and(|b| b.applied == busy_index)
                && s.families[activation].oldest_due_age == Some(Duration::from_secs(1))
        }) => {}
    }
    assert_eq!(
        view.snapshot().families[activation].problem,
        Some(TimerProblem::Ambiguous)
    );
    let [last, idle] = cycle().await?;
    assert_eq!(last.scheduled_activated, 1);
    assert!(idle.is_idle());
    assert_ne!(view.snapshot().families[activation].check, Check::Ready);
    tokio::select! {
        never = &mut supervisor => match never {},
        () = wait_for("fresh confirmation of drained scheduled index", || {
            view.snapshot().families[activation].check == Check::Ready
        }) => {}
    }
    let confirmed = view.snapshot();
    assert_eq!(confirmed.families[activation].problem, None);
    assert_eq!(confirmed.families[activation].oldest_due_age, None);
    for family in confirmed.families {
        if !family.frontier_known {
            assert_eq!(family.oldest_due_age, None);
            assert_ne!(confirmed.timers, Check::Ready);
        }
    }
    println!("owner-confirmed drain after lost activation: {confirmed:?}");
    assert_eq!(count() - before, 27);
    assert_eq!(first.commands_failed, 1);
    stop_broker(broker).await;
    drop(cluster.finish_and_keep_dir().await);
    Ok(())
}

#[cfg(feature = "local-partition-test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loopback_lost_mutation_reply_preserves_unknown_without_resubmission() -> TestResult {
    let cluster = ReplicatedCluster::start(1_000, 300).await;
    cluster.wait_for_leader(0).await;

    let ns = NamespaceName::new(NAMESPACE)?;
    let follower_broker = Broker::spawn_replicated(cluster.forward_router(1), Handle::current());
    let handle = follower_broker.handle();
    handle
        .submit(
            ns.clone(),
            EntityPath::new("sessions")?,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    lock_duration_millis: SESSION_LOCK_MILLIS,
                    ..QueueConfig::default()
                },
            },
        )
        .await?;

    let amqp = RunningAmqp::start(handle.clone()).await?;
    let mut conn = amqp.connect("loopback-unknown-client").await?;
    let mut session = Session::begin(&mut conn).await?;
    let mut sender = Sender::attach(&mut session, "s-sender", "sessions").await?;
    assert!(matches!(
        sender
            .send(make_message("s-1", b"body", None, Some("cart"), &[], None))
            .await?,
        Outcome::Accepted(_)
    ));
    let rx = Receiver::builder()
        .name("s-rx")
        .source(session_source("sessions", Some("cart")))
        .attach(&mut session)
        .await?;
    let mut mgmt =
        ManagementClient::attach(&mut session, "sessions", "s-mgmt", Some(8_192)).await?;
    let (set_status, _) = mgmt
        .call(
            protocol_amqp::SET_SESSION_STATE_OPERATION,
            Some("s-rx"),
            amqp_map([
                (protocol_amqp::SESSION_ID, Value::String("cart".into())),
                (
                    protocol_amqp::SESSION_STATE,
                    Value::Binary(b"v1".to_vec().into()),
                ),
            ]),
        )
        .await?;
    assert_eq!(set_status, 200);

    let lose_on_leader = &cluster.lose_mutation_reply[0];
    let follower_forwards = &cluster.mutation_forward_count[1];

    // 1. Lost reply on GetSessionState (command-path) -> 500 INTERNAL_ERROR, single forward.
    let before = follower_forwards();
    lose_on_leader();
    let (status, resp) = mgmt
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            Some("s-rx"),
            amqp_map([(protocol_amqp::SESSION_ID, Value::String("cart".into()))]),
        )
        .await?;
    assert_eq!(status, 500);
    assert_eq!(
        error_condition_of(&resp),
        Some(protocol_amqp::INTERNAL_ERROR)
    );
    assert_eq!(follower_forwards() - before, 1);

    // 2. Lost reply on Peek (command-path) -> 500 INTERNAL_ERROR, single forward.
    let before = follower_forwards();
    lose_on_leader();
    let (status, resp) = mgmt
        .call(
            protocol_amqp::PEEK_MESSAGE_OPERATION,
            Some("s-rx"),
            amqp_map([
                ("from-sequence-number", Value::Long(0)),
                ("message-count", Value::Int(5)),
                (protocol_amqp::SESSION_ID, Value::String("cart".into())),
            ]),
        )
        .await?;
    assert_eq!(status, 500);
    assert_eq!(
        error_condition_of(&resp),
        Some(protocol_amqp::INTERNAL_ERROR)
    );
    assert_eq!(follower_forwards() - before, 1);

    // 3. Lost reply on RenewSessionLock -> 500 INTERNAL_ERROR, single forward, original committed!
    cluster.set_all_clocks(20_000);
    let before = follower_forwards();
    lose_on_leader();
    let (status, resp) = mgmt
        .call(
            protocol_amqp::RENEW_SESSION_LOCK_OPERATION,
            Some("s-rx"),
            amqp_map([(protocol_amqp::SESSION_ID, Value::String("cart".into()))]),
        )
        .await?;
    assert_eq!(status, 500);
    assert_eq!(
        error_condition_of(&resp),
        Some(protocol_amqp::INTERNAL_ERROR)
    );
    assert_eq!(follower_forwards() - before, 1);
    // Advance past the original 31_000 expiry (still before renewed 50_000): grant stays alive!
    cluster.set_all_clocks(40_000);
    let (still_alive, _) = mgmt
        .call(
            protocol_amqp::GET_SESSION_STATE_OPERATION,
            Some("s-rx"),
            amqp_map([(protocol_amqp::SESSION_ID, Value::String("cart".into()))]),
        )
        .await?;
    assert_eq!(
        still_alive, 200,
        "committed renewal whose reply was lost must have extended the session hold"
    );

    // 4. Lost reply on AcceptSession -> attach refused cleanly with single forward (no reacquisition).
    let before = follower_forwards();
    lose_on_leader();
    let mut lost_accept = Receiver::builder()
        .name("s-rx-lost")
        .source(session_source("sessions", Some("cart-2")))
        .attach(&mut session)
        .await?;
    assert!(matches!(
        timeout(WAIT, lost_accept.recv()).await?,
        Err(amqp::EngineError::RemoteDetached)
    ));
    assert_eq!(
        lost_accept
            .detach_error()
            .as_ref()
            .map(|e| e.condition.as_symbol()),
        Some(Symbol::from(protocol_amqp::INTERNAL_ERROR))
    );
    assert_eq!(follower_forwards() - before, 1);

    rx.close().await?;
    mgmt.close().await?;
    sender.close().await?;
    conn.close().await?;
    amqp.stop().await?;
    stop_broker(follower_broker).await;
    let _dir = cluster.finish_and_keep_dir().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_boundary_and_bounded_timer_sweeps_across_failover_and_reopen() -> TestResult {
    let mut cluster = ReplicatedCluster::start(1_000, 300).await;
    cluster.wait_for_leader(0).await;

    let ns = NamespaceName::new(NAMESPACE)?;
    let broker = Broker::spawn_replicated(cluster.forward_router(1), Handle::current());
    let handle = broker.handle();

    // Provision queues and topics covering scheduling, dedupe, TTL (DLQ vs delete), sessions, and pagination.
    for (name, config) in [
        ("page-q-a", QueueConfig::default()),
        ("page-q-b", QueueConfig::default()),
        (
            "sched-q",
            QueueConfig {
                requires_duplicate_detection: true,
                duplicate_detection_history_millis: domain::MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
                ..QueueConfig::default()
            },
        ),
        (
            "sess-q",
            QueueConfig {
                requires_session: true,
                lock_duration_millis: SESSION_LOCK_MILLIS,
                ..QueueConfig::default()
            },
        ),
        (
            "ttl-del-q",
            QueueConfig {
                dead_lettering_on_message_expiration: false,
                ..QueueConfig::default()
            },
        ),
        (
            "ttl-dlq-q",
            QueueConfig {
                dead_lettering_on_message_expiration: true,
                lock_duration_millis: 10_000,
                ..QueueConfig::default()
            },
        ),
    ] {
        handle
            .submit(
                ns.clone(),
                EntityPath::new(name)?,
                CommandKind::CreateQueue { config },
            )
            .await?;
    }

    let sched_topic = EntityPath::new("sched-t")?;
    handle
        .submit(
            ns.clone(),
            sched_topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig {
                    requires_duplicate_detection: true,
                    duplicate_detection_history_millis:
                        domain::MIN_DUPLICATE_DETECTION_HISTORY_MILLIS,
                    ..TopicConfig::default()
                },
            },
        )
        .await?;
    for (sub_name, subject) in [("sub-a", "v1.event"), ("sub-b", "v2.event")] {
        let sub = SubscriptionName::new(sub_name)?;
        handle
            .submit(
                ns.clone(),
                sched_topic.clone(),
                CommandKind::CreateSubscription {
                    name: sub.clone(),
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;
        let sub_path = sched_topic.subscription(&sub)?;
        handle
            .submit(
                ns.clone(),
                sub_path.clone(),
                CommandKind::DeleteRule {
                    name: RuleName::new(domain::DEFAULT_RULE_NAME)?,
                },
            )
            .await?;
        handle
            .submit(
                ns.clone(),
                sub_path,
                CommandKind::CreateRule {
                    name: RuleName::new("match-subj")?,
                    filter: RuleFilter::Correlation(CorrelationFilter {
                        subject: Some(subject.into()),
                        ..CorrelationFilter::default()
                    }),
                },
            )
            .await?;
    }

    let amqp = RunningAmqp::start(handle.clone()).await?;
    let mut conn = amqp.connect("box3-client").await?;
    let mut session = Session::begin(&mut conn).await?;

    // 1. Schedule via management AND transfer annotation; verify hidden before due, visible to Peek.
    let mut sched_mgmt =
        ManagementClient::attach(&mut session, "sched-q", "sched-q-mgmt", Some(8_192)).await?;
    let m_cancel = make_message("cancel-me", b"cancel", None, None, &[], Some(5_000));
    let m_keep = make_message("keep-me", b"keep", None, None, &[], Some(5_000));
    let m_later = make_message("keep-later", b"later", None, None, &[], Some(100_000));
    let (sched_status, sched_resp) = sched_mgmt
        .call(
            protocol_amqp::SCHEDULE_MESSAGE_OPERATION,
            None,
            amqp_map([(
                "messages",
                Value::List(vec![
                    schedule_entry("cancel-me", &m_cancel)?,
                    schedule_entry("keep-me", &m_keep)?,
                    schedule_entry("keep-later", &m_later)?,
                ]),
            )]),
        )
        .await?;
    assert_eq!(sched_status, 200);
    let sched_seqs = sequence_numbers_from_response(&sched_resp)?;
    let [cancel_seq, keep_seq, later_seq]: [i64; 3] = sched_seqs.as_slice().try_into()?;

    let mut sched_sender = Sender::attach(&mut session, "sched-sender", "sched-q").await?;
    assert!(matches!(
        sched_sender
            .send(make_message(
                "transfer-sched",
                b"via-transfer",
                None,
                None,
                &[],
                Some(5_000),
            ))
            .await?,
        Outcome::Accepted(_)
    ));

    // Before due (t = 1_000), Receive sees nothing while Peek sees all 4 placeholders.
    let before_due_rx = handle
        .submit(
            ns.clone(),
            EntityPath::new("sched-q")?,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
        )
        .await?;
    assert_eq!(before_due_rx, CommandOutcome::Received(None));
    assert_eq!(
        peek_ids(&handle, "sched-q").await?,
        ["cancel-me", "keep-me", "keep-later", "transfer-sched"]
    );

    // Invalid cancel batches (missing + duplicate) make ZERO partial change.
    let (missing_cancel, _) = sched_mgmt
        .call(
            protocol_amqp::CANCEL_SCHEDULED_MESSAGE_OPERATION,
            None,
            amqp_map([(
                "sequence-numbers",
                Value::Array(Array::from(vec![
                    Value::Long(cancel_seq),
                    Value::Long(999_999),
                ])),
            )]),
        )
        .await?;
    assert_eq!(missing_cancel, 404);
    let (dup_cancel, _) = sched_mgmt
        .call(
            protocol_amqp::CANCEL_SCHEDULED_MESSAGE_OPERATION,
            None,
            amqp_map([(
                "sequence-numbers",
                Value::Array(Array::from(vec![
                    Value::Long(cancel_seq),
                    Value::Long(cancel_seq),
                ])),
            )]),
        )
        .await?;
    assert_eq!(dup_cancel, 400);
    assert_eq!(
        peek_ids(&handle, "sched-q").await?,
        ["cancel-me", "keep-me", "keep-later", "transfer-sched"],
        "invalid cancel batches must leave every scheduled placeholder untouched"
    );

    // Valid cancel removes only `cancel-me`.
    let (ok_cancel, _) = sched_mgmt
        .call(
            protocol_amqp::CANCEL_SCHEDULED_MESSAGE_OPERATION,
            None,
            amqp_map([(
                "sequence-numbers",
                Value::Array(Array::from(vec![Value::Long(cancel_seq)])),
            )]),
        )
        .await?;
    assert_eq!(ok_cancel, 200);
    assert_eq!(
        peek_ids(&handle, "sched-q").await?,
        ["keep-me", "keep-later", "transfer-sched"]
    );

    // Schedule topic message, then swap rules BEFORE due so current rules must apply at activation.
    let mut topic_sender = Sender::attach(&mut session, "sched-t-sender", "sched-t").await?;
    assert!(matches!(
        topic_sender
            .send(make_message(
                "topic-rule-change",
                b"fanout",
                Some("v2.event"),
                None,
                &[],
                Some(5_000),
            ))
            .await?,
        Outcome::Accepted(_)
    ));
    let sub_a = sched_topic.subscription(&SubscriptionName::new("sub-a")?)?;
    let sub_b = sched_topic.subscription(&SubscriptionName::new("sub-b")?)?;
    for (sub_path, new_subject) in [(&sub_a, "v2.event"), (&sub_b, "never.event")] {
        handle
            .submit(
                ns.clone(),
                sub_path.clone(),
                CommandKind::DeleteRule {
                    name: RuleName::new("match-subj")?,
                },
            )
            .await?;
        handle
            .submit(
                ns.clone(),
                sub_path.clone(),
                CommandKind::CreateRule {
                    name: RuleName::new("match-subj")?,
                    filter: RuleFilter::Correlation(CorrelationFilter {
                        subject: Some(new_subject.into()),
                        ..CorrelationFilter::default()
                    }),
                },
            )
            .await?;
    }

    // Seed TTL messages (one DLQ, one delete).
    for (q, id) in [("ttl-dlq-q", "exp-to-dlq"), ("ttl-del-q", "exp-to-del")] {
        let mut msg = make_message(id, b"ttl", None, None, &[], None);
        msg.header = Some(Header {
            ttl: Some(1_000),
            ..Header::default()
        });
        let mut s = Sender::attach(&mut session, format!("{q}-sender"), q).await?;
        assert!(matches!(s.send(msg).await?, Outcome::Accepted(_)));
        s.close().await?;
    }

    // Leader failover before due activation!
    let new_leader = cluster.failover_from(0).await;
    assert!(new_leader == 1 || new_leader == 2);

    // Advance to t=5_000 and activate with a bounded timer worker.
    cluster.set_all_clocks(5_000);
    let activation_report = run_sweep_once(&handle).await?;
    assert_eq!(activation_report.commands_failed, 0);
    assert_eq!(activation_report.scheduled_activated, 3); // keep-me + transfer-sched + topic-rule-change
    assert_eq!(activation_report.messages_dead_lettered, 1);
    assert_eq!(activation_report.messages_deleted, 1);
    assert!(
        peek_ids(&handle, "ttl-del-q/$deadletterqueue")
            .await?
            .is_empty()
    );

    // Current topic rules applied at activation: sub-a received it, sub-b did not.
    assert_eq!(
        peek_ids(&handle, "sched-t/subscriptions/sub-a").await?,
        ["topic-rule-change"]
    );
    assert!(
        peek_ids(&handle, "sched-t/subscriptions/sub-b")
            .await?
            .is_empty()
    );

    // Activated ready sequences are strictly greater than placeholder sequences and assigned ONCE.
    let mut sched_rx = Receiver::attach(&mut session, "sched-rx", "sched-q").await?;
    let a1 = timeout(WAIT, sched_rx.recv()).await??;
    let a2 = timeout(WAIT, sched_rx.recv()).await??;
    assert_eq!(message_id_of(a1.message()).as_deref(), Some("keep-me"));
    assert_eq!(
        message_id_of(a2.message()).as_deref(),
        Some("transfer-sched")
    );
    assert!(sequence_of(a1.message()) > keep_seq);
    assert!(sequence_of(a2.message()) > keep_seq);
    sched_rx.accept(&a1).await?;
    sched_rx.accept(&a2).await?;
    sched_rx.close().await?;

    // Post-activation cancel batch `[activated_placeholder, still_scheduled]` fails atomically.
    let (post_cancel, _) = sched_mgmt
        .call(
            protocol_amqp::CANCEL_SCHEDULED_MESSAGE_OPERATION,
            None,
            amqp_map([(
                "sequence-numbers",
                Value::Array(Array::from(vec![
                    Value::Long(keep_seq),
                    Value::Long(later_seq),
                ])),
            )]),
        )
        .await?;
    assert_eq!(post_cancel, 404);
    assert_eq!(
        peek_ids(&handle, "sched-q").await?,
        ["keep-later"],
        "failed post-activation cancel batch must leave still-scheduled message intact"
    );

    // Lock the expired DLQ message so we prove DLQ lock expiry runs while DLQ never activates.
    let mut ttl_dlq_rx =
        Receiver::attach(&mut session, "ttl-dlq-rx", "ttl-dlq-q/$deadletterqueue").await?;
    let dlq_msg = timeout(WAIT, ttl_dlq_rx.recv()).await??;
    assert_eq!(
        message_id_of(dlq_msg.message()).as_deref(),
        Some("exp-to-dlq")
    );

    // 2. Renewed session grant survives stale due lock-check discovery; expired old grant releases.
    let mut sess_q_sender = Sender::attach(&mut session, "sess-q-sender", "sess-q").await?;
    for (id, sid) in [("rs-1", "renew-s"), ("es-1", "expire-s")] {
        assert!(matches!(
            sess_q_sender
                .send(make_message(id, b"s", None, Some(sid), &[], None))
                .await?,
            Outcome::Accepted(_)
        ));
    }
    let mut renew_rx = Receiver::builder()
        .name("renew-s-link")
        .source(session_source("sess-q", Some("renew-s")))
        .attach(&mut session)
        .await?;
    let renew_delivery = timeout(WAIT, renew_rx.recv()).await??;
    let mut expire_rx = Receiver::builder()
        .name("expire-s-link")
        .source(session_source("sess-q", Some("expire-s")))
        .attach(&mut session)
        .await?;
    let _expire_delivery = timeout(WAIT, expire_rx.recv()).await??;

    // Renew `renew-s` at t=25_000 (moves session deadline from 35_000 to 55_000 while due lock
    // index entry remains at 35_000).
    cluster.set_all_clocks(25_000);
    let mut sess_q_mgmt =
        ManagementClient::attach(&mut session, "sess-q", "sess-q-mgmt", Some(8_192)).await?;
    let (renew_ok, _) = sess_q_mgmt
        .call(
            protocol_amqp::RENEW_SESSION_LOCK_OPERATION,
            Some("renew-s-link"),
            amqp_map([(protocol_amqp::SESSION_ID, Value::String("renew-s".into()))]),
        )
        .await?;
    assert_eq!(renew_ok, 200);

    // At t=36_000, explicitly sweep via the surviving follower so every timer outcome
    // (including `LocksExpiredWithReschedules`) is verified over loopback forwarding:
    // - `renew-s` stale due lock check at 35_000 is rescheduled to 55_000 (not returned to ready!)
    // - `expire-s` session expires (released == 1) and its lock returns to ready
    // - `ttl-dlq-q/$deadletterqueue` lock (at 15_000) expires cleanly
    // - duplicate history from t=1_000 (window 20_000, due 21_000) expires on BOTH sched-q & sched-t!
    let surviving_follower = if new_leader == 1 { 2 } else { 1 };
    let follower_timer_broker = Broker::spawn_replicated(
        cluster.forward_router(surviving_follower),
        Handle::current(),
    );
    let follower_timer_handle = follower_timer_broker.handle();
    cluster.set_all_clocks(36_000);
    let sweep36 = run_sweep_once(&follower_timer_handle).await?;
    stop_broker(follower_timer_broker).await;
    assert_eq!(sweep36.commands_failed, 0);
    assert!(
        sweep36.lock_checks_rescheduled >= 1,
        "renewed session grant must reschedule stale due lock check: {sweep36:?}"
    );
    assert!(sweep36.sessions_released >= 1);
    assert!(
        sweep36.locks_returned_to_ready >= 1,
        "DLQ and expired session locks must expire cleanly"
    );
    assert!(
        sweep36.duplicate_history_removed >= 2,
        "duplicate history must expire on both queue and topic: {sweep36:?}"
    );

    // `renew-s` still owns its grant and completes its message cleanly!
    renew_rx.accept(&renew_delivery).await?;
    renew_rx.close().await?;
    let _ = expire_rx.close().await;
    // DLQ lock expired and returned `exp-to-dlq` to ready with delivery_count == 1.
    let dlq_redelivered = timeout(WAIT, ttl_dlq_rx.recv()).await??;
    assert_eq!(
        message_id_of(dlq_redelivered.message()).as_deref(),
        Some("exp-to-dlq")
    );
    assert_eq!(
        dlq_redelivered
            .message()
            .header
            .as_ref()
            .unwrap()
            .delivery_count,
        1
    );
    ttl_dlq_rx.accept(&dlq_redelivered).await?;
    ttl_dlq_rx.close().await?;

    // Duplicate IDs on both `sched-q` and `sched-t` are now accepted fresh rather than suppressed.
    assert!(matches!(
        sched_sender
            .send(make_message(
                "keep-me",
                b"fresh-after-expiry",
                None,
                None,
                &[],
                None
            ))
            .await?,
        Outcome::Accepted(_)
    ));
    assert!(
        peek_ids(&handle, "sched-q")
            .await?
            .contains(&String::from("keep-me"))
    );
    assert!(matches!(
        topic_sender
            .send(make_message(
                "topic-rule-change",
                b"fresh-topic-after-expiry",
                Some("v2.event"),
                None,
                &[],
                None,
            ))
            .await?,
        Outcome::Accepted(_)
    ));
    assert_eq!(
        peek_ids(&handle, "sched-t/subscriptions/sub-a")
            .await?
            .len(),
        2
    );

    // 3. Saturated-page fairness across bounded queue pages AND cold store reopen!
    let saturated_total = TIMER_SCAN_LIMIT * 2 + 5; // 517 due messages on page-q-a
    let page_a = EntityPath::new("page-q-a")?;
    let page_b = EntityPath::new("page-q-b")?;
    let mut remaining = saturated_total;
    let mut seq_idx = 0usize;
    while remaining > 0 {
        let chunk = remaining.min(32);
        let batch = (0..chunk)
            .map(|_| {
                let id = format!("sat-{seq_idx}");
                seq_idx += 1;
                MessageInput {
                    message_id: id,
                    body: b"s".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(36_000)),
                    envelope: None,
                }
            })
            .collect();
        handle
            .submit(
                ns.clone(),
                page_a.clone(),
                CommandKind::SendBatch { messages: batch },
            )
            .await?;
        remaining -= chunk;
    }
    handle
        .submit(
            ns.clone(),
            page_b.clone(),
            CommandKind::Send {
                message_id: "page-b-due".into(),
                body: b"b".to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: Some(Timestamp::from_millis(36_000)),
                envelope: None,
            },
        )
        .await?;

    // Bounded worker: 2 queues per page, 2 rounds per index -> page 1 (`page-q-a` + DLQ) saturates
    // at 2 * TIMER_SCAN_LIMIT activations; page 2 (`page-q-b` + DLQ) activates `page-b-due` without starvation!
    let bounded_handle = handle.clone();
    let (first_page, second_page) = tokio::task::spawn_blocking(move || {
        let worker = TimerWorker::with_bounds(&bounded_handle, 2, 2, 2);
        let first = worker.sweep_once().unwrap();
        let second = worker.sweep_once().unwrap();
        (first, second)
    })
    .await?;
    assert_eq!(first_page.queues_swept, 2);
    assert_eq!(
        first_page.scheduled_activated as usize,
        TIMER_SCAN_LIMIT * 2
    );
    assert!(
        first_page.work_remaining,
        "saturated page must flag follow-up"
    );
    assert_eq!(second_page.queues_swept, 2);
    assert_eq!(
        second_page.scheduled_activated, 1,
        "later page must make progress even while an earlier page was saturated"
    );
    assert!(
        second_page.work_remaining,
        "clean page 2 must still carry follow-up until saturated page 1 drains"
    );

    // Close client, listener, and broker cleanly, then COLD REOPEN all 3 Fjall stores from disk!
    sess_q_mgmt.close().await?;
    sess_q_sender.close().await?;
    sched_mgmt.close().await?;
    sched_sender.close().await?;
    topic_sender.close().await?;
    conn.close().await?;
    amqp.stop().await?;
    stop_broker(broker).await;

    let reopened_leader = cluster.reopen_all(37_000, new_leader).await;
    let follower_after_reopen = (reopened_leader + 1) % 3;
    let reopened_broker = Broker::spawn_replicated(
        cluster.forward_router(follower_after_reopen),
        Handle::current(),
    );
    let reopened_handle = reopened_broker.handle();

    // Fresh bounded worker after cold reopen independently discovers and drains the remaining 5!
    let drain_handle = reopened_handle.clone();
    let drained_after_reopen = tokio::task::spawn_blocking(move || {
        let worker = TimerWorker::with_bounds(&drain_handle, 2, 2, 2);
        let mut total = 0u32;
        for _ in 0..16 {
            let report = worker.sweep_once().unwrap();
            assert_eq!(report.commands_failed, 0);
            total += report.scheduled_activated;
            if total == 5 && !report.work_remaining {
                break;
            }
        }
        total
    })
    .await?;
    assert_eq!(
        drained_after_reopen, 5,
        "cold reopen must independently rediscover and drain the remaining 5 due messages"
    );
    assert_eq!(
        reopened_handle
            .ready_sequences(ns.clone(), page_a.clone(), 256)
            .await?
            .len(),
        256
    );
    let mut total_ready = 0usize;
    let mut from_seq = SequenceNumber::new(0);
    loop {
        let CommandOutcome::Peeked(rows) = reopened_handle
            .submit(
                ns.clone(),
                page_a.clone(),
                CommandKind::Peek {
                    from_sequence: from_seq,
                    max_messages: 256,
                    session: None,
                },
            )
            .await?
        else {
            return Err("expected Peeked outcome for page-q-a".into());
        };
        if rows.is_empty() {
            break;
        }
        total_ready += rows.len();
        from_seq = SequenceNumber::new(rows.last().unwrap().sequence.as_u64() + 1);
    }
    assert_eq!(total_ready, saturated_total);
    assert_eq!(
        reopened_handle
            .ready_sequences(ns.clone(), page_b, 8)
            .await?
            .len(),
        1
    );

    stop_broker(reopened_broker).await;
    cluster.sync_living_followers_to(reopened_leader).await;
    let leader_store = cluster.store_path(reopened_leader);
    let _dir = cluster.finish_and_keep_dir().await;

    // Verify ZERO ActivateScheduled commands were ever proposed against any DLQ shadow.
    let (proposals, _) = persisted_proposals(&leader_store)?;
    assert!(
        !proposals.iter().any(|p| {
            matches!(p.command().kind, CommandKind::ActivateScheduled)
                && p.command().entity.is_dead_letter_queue()
        }),
        "timer must never spend an original activating a dead-letter queue"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capacity_deferral_leaves_independently_rediscovered_timer_work() -> TestResult {
    let ns = NamespaceName::new(NAMESPACE)?;
    let topic = EntityPath::new("finite-events")?;
    let directory = tempfile::tempdir()?;
    let fill = make_message("filler", &[42u8; 800], None, None, &[], None);
    let due = make_message("due-topic-msg", &[42u8; 800], None, None, &[], Some(2_000));
    let children = ["one", "two"];

    // Measure baseline usage so the limit allows filler + due placeholder, but defers fan-out.
    let mut probe = TopicLedger::memory(ns.clone(), topic.clone())?;
    let mut apply_probe = |kind| {
        probe.apply(&Command::new(
            ns.clone(),
            topic.clone(),
            Timestamp::from_millis(1_000),
            kind,
        ))
    };
    apply_probe(CommandKind::CreateTopic {
        config: TopicConfig::default(),
    })?;
    for name in children {
        apply_probe(CommandKind::CreateSubscription {
            name: SubscriptionName::new(name)?,
            config: SubscriptionConfig::default(),
        })?;
    }
    for msg in [&fill, &due] {
        apply_probe(CommandKind::SendContent {
            content: MessageContent::Amqp(encode_message(msg)?),
        })?;
    }
    let limit = NonZeroU64::new(probe.usage()?.bytes() + 128).unwrap();

    let ledger = TopicLedger::create_fjall_with_limit(
        directory.path(),
        ns.clone(),
        topic.clone(),
        Some(limit),
    )?;
    let clock = ManualClock::at(1_000);
    let broker = Broker::spawn_finite_topic(ledger, clock.clone())?;
    let handle = broker.handle();
    handle
        .submit(
            ns.clone(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await?;
    for name in children {
        handle
            .submit(
                ns.clone(),
                topic.clone(),
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new(name)?,
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;
    }

    let amqp = RunningAmqp::start(handle.clone()).await?;
    let mut conn = amqp.connect("capacity-defer-client").await?;
    let mut session = Session::begin(&mut conn).await?;
    let mut sender = Sender::attach(&mut session, "cap-sender", "finite-events").await?;
    assert!(matches!(sender.send(fill).await?, Outcome::Accepted(_)));
    assert!(matches!(sender.send(due).await?, Outcome::Accepted(_)));

    // At due time, timer activation is deferred cleanly for capacity without failing or spinning.
    clock.set(2_000);
    let deferred_report = run_sweep_once(&handle).await?;
    assert_eq!(deferred_report.scheduled_activated, 0);
    assert_eq!(deferred_report.topic_activations_deferred_for_capacity, 1);
    assert_eq!(deferred_report.commands_failed, 0);
    assert!(!deferred_report.work_remaining);
    assert_eq!(peek_ids(&handle, "finite-events").await?, ["due-topic-msg"]);

    // Drain filler copies from both subscriptions so capacity frees up.
    for sub in [
        "finite-events/Subscriptions/one",
        "finite-events/Subscriptions/two",
    ] {
        let mut rx = Receiver::attach(&mut session, format!("rx-{sub}"), sub).await?;
        let d = timeout(WAIT, rx.recv()).await??;
        assert_eq!(message_id_of(d.message()).as_deref(), Some("filler"));
        rx.accept(&d).await?;
        rx.close().await?;
    }
    sender.close().await?;
    conn.close().await?;
    amqp.stop().await?;
    stop_broker(broker).await;

    // Reopen the Fjall TopicLedger cold and prove a fresh TimerWorker independently rediscovers
    // and activates the deferred scheduled publication without replaying any client mutation.
    let reopened_ledger = TopicLedger::reopen_fjall(directory.path(), ns.clone(), topic.clone())?;
    let reopened_clock = ManualClock::at(3_000);
    let reopened_broker = Broker::spawn_finite_topic(reopened_ledger, reopened_clock)?;
    let reopened_handle = reopened_broker.handle();
    let activated_report = run_sweep_once(&reopened_handle).await?;
    assert_eq!(activated_report.scheduled_activated, 1);
    assert_eq!(activated_report.topic_activations_deferred_for_capacity, 0);
    assert_eq!(activated_report.commands_failed, 0);
    assert!(
        peek_ids(&reopened_handle, "finite-events")
            .await?
            .is_empty()
    );
    for sub in [
        "finite-events/subscriptions/one",
        "finite-events/subscriptions/two",
    ] {
        assert_eq!(peek_ids(&reopened_handle, sub).await?, ["due-topic-msg"]);
    }
    stop_broker(reopened_broker).await;
    Ok(())
}
