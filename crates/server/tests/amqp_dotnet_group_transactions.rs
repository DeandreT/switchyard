//! Pinned .NET SDK (`Azure.Messaging.ServiceBus` 7.21.0 & 7.20.2) TLS/CBS
//! qualification for #537 immutable placement-group transactions over a real
//! three-replica fixed-group Fjall cluster.
//!
//! Ordinary workspace test runs ignore these gates; invoke explicitly with
//! `-- --ignored --nocapture --test-threads=1`.
#![cfg(target_os = "linux")]
#![cfg_attr(test, recursion_limit = "256")]

#[path = "local_replicated_server/endpoints.rs"]
mod endpoints;
#[allow(dead_code)]
mod sdk_child;
#[path = "../src/test_deadline.rs"]
mod test_deadline;

use std::{
    error::Error,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use amqp::{Body, MessageId, Symbol, Value, decode_stored_message};
use auth::{PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule};
use cluster::consensus::{
    ConsensusIdentity, Voter,
    driver::{
        DriverOptions, Role as RaftRole,
        application::ApplicationLimits,
        primary::{
            ForwardOwner, ForwardPlacement, PrimaryClock, PrimaryOwner, PrimaryReplica,
            PrimaryRouter,
        },
    },
};
use domain::{
    BrokerError, CommandKind, CommandOutcome, EntityBinding, EntityPath, NamespaceName,
    PlacementBoundAuthority, PlacementGroupTransaction, QueueConfig, RuleFilter, RuleName,
    SequenceNumber, SqlRuleAction, SqlRuleFilter, StateMachine, SubscriptionConfig,
    SubscriptionName, Timestamp, TopicConfig, TransactionPlacement, TransactionTargetRole,
};
use endpoints::EndpointLease;
use protocol_amqp::{
    AmqpListener, Broker as AmqpBroker, BrokerRejection, ManagedConnectionActor, RequestControl,
    SharedAccessAuthentication,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use sdk_child::{SdkRun, matrix, pins::SdkPin};
use server::{Broker, PlacementGroupTransactionBroker};
use storage::{ConsensusBackend, ConsensusFjallStore, MemoryStore, StateStore, WriteBatch};
use test_deadline::WAIT;
use tokio::{
    net::TcpListener,
    runtime::Handle,
    sync::Notify,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const HOST: &str = "tenant.servicebus.windows.net";
const RULE: &str = "placement-group-transaction-fixture";
const KEY: &str = "local-placement-tx-test-key";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Linux, dotnet 10 and a pinned NuGet restore"]
async fn declared_current_replicated_fjall_placement_group_transactions() -> TestResult {
    run(SdkPin::DeclaredCurrent).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Linux, dotnet 10 and a pinned NuGet restore"]
async fn previous_replicated_fjall_placement_group_transactions() -> TestResult {
    run(SdkPin::Previous).await
}

/// Thin wrapper over `PlacementGroupTransactionBroker` that injects a
/// deterministic `StaleEntityBinding` on transactional settlement of `stale-q`
/// so the real .NET SDK exercises the non-fallback `amqp:transaction:rollback`
/// Complete path without mutating replicated storage.
#[derive(Clone)]
struct ControlledSdkBroker {
    inner: PlacementGroupTransactionBroker,
}

impl AmqpBroker for ControlledSdkBroker {
    fn for_managed_connection(&self, actor: ManagedConnectionActor) -> Self {
        Self {
            inner: self.inner.for_managed_connection(actor),
        }
    }

    fn supports_queue_transactions(&self) -> bool {
        self.inner.supports_queue_transactions()
    }

    fn transaction_placement(&self) -> Option<TransactionPlacement> {
        self.inner.transaction_placement()
    }

    async fn validate_transaction_target(
        &self,
        authority: PlacementBoundAuthority,
        role: TransactionTargetRole,
    ) -> Result<(), BrokerRejection> {
        if authority.binding().target().as_str() == "stale-q"
            && role == TransactionTargetRole::QueueSettle
        {
            return Err(BrokerRejection::Refused(BrokerError::StaleEntityBinding));
        }
        self.inner
            .validate_transaction_target(authority, role)
            .await
    }

    async fn submit_placement_group_transaction(
        &self,
        transaction: PlacementGroupTransaction,
        deadline: Instant,
    ) -> Result<(), BrokerRejection> {
        self.inner
            .submit_placement_group_transaction(transaction, deadline)
            .await
    }

    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, BrokerRejection> {
        self.inner.bind_entity(namespace, entity).await
    }

    async fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, BrokerRejection> {
        self.inner
            .bind_entity_with_control(namespace, entity, control)
            .await
    }

    async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        self.inner.submit_bound(binding, kind).await
    }

    async fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        self.inner
            .submit_bound_with_control(binding, kind, control)
            .await
    }

    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        self.inner.submit(namespace, entity, kind).await
    }

    async fn submit_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        self.inner
            .submit_with_control(namespace, entity, kind, control)
            .await
    }

    fn deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl std::future::Future<Output = ()> + Send {
        self.inner.deliverable(namespace, entity)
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

fn current_epoch_millis() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after UNIX_EPOCH")
            .as_millis(),
    )
    .expect("millis fit u64")
}

async fn run(pin: SdkPin) -> TestResult {
    println!(
        "SDK_PLACEMENT_GROUP_TX_CELL pin={} backend=replicated-fjall-3node transport=tcp",
        pin.selector(),
    );

    let namespace = NamespaceName::new("tenant")?;
    let lease = EndpointLease::reserve()?;
    let addrs = lease.addresses();
    let directory = tempfile::tempdir()?;
    let identity = ConsensusIdentity::new(
        "dotnet-tx-group-537".into(),
        "group-one".into(),
        namespace.clone(),
        [
            Voter {
                id: 1,
                endpoint: addrs[0],
            },
            Voter {
                id: 2,
                endpoint: addrs[1],
            },
            Voter {
                id: 3,
                endpoint: addrs[2],
            },
        ],
    )?;
    let fwd_placement = ForwardPlacement::new(identity.clone(), [addrs[3], addrs[4], addrs[5]])?;
    let options = DriverOptions {
        tick_interval: None,
        election_ticks: 10,
        ..Default::default()
    };
    let mut limits = ApplicationLimits {
        max_originals: 4,
        ..Default::default()
    };
    limits.original_bytes = 4 * limits.original_charge().ok_or("original_charge overflow")?;

    // Monotonic wall-anchored clock so SDK `DateTimeOffset.UtcNow.AddMinutes(10)`
    // schedules are genuinely future relative to the primary's stamped timestamps.
    let clock_floor = Arc::new(AtomicU64::new(current_epoch_millis()));
    let mut replicas: Vec<PrimaryReplica> = Vec::with_capacity(3);
    let mut routers: Vec<PrimaryRouter> = Vec::with_capacity(3);
    let mut owners: Vec<JoinHandle<PrimaryOwner>> = Vec::with_capacity(3);
    let mut forward_stops: Vec<Arc<Notify>> = Vec::with_capacity(3);
    let mut forward_tasks: Vec<JoinHandle<()>> = Vec::with_capacity(3);

    for i in 0..3 {
        let floor_ref = Arc::clone(&clock_floor);
        let clock = PrimaryClock::new(
            move || {
                let wall = current_epoch_millis();
                let mut current = floor_ref.load(Ordering::SeqCst);
                loop {
                    let next = wall.max(current.saturating_add(1));
                    match floor_ref.compare_exchange(
                        current,
                        next,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => return Timestamp::from_millis(next),
                        Err(actual) => current = actual,
                    }
                }
            },
            500,
        );
        let (mut owner, replica) = PrimaryOwner::bind(
            identity.clone(),
            i as u64 + 1,
            options.clone(),
            limits,
            clock,
            true,
            || ConsensusFjallStore::open(directory.path().join(format!("store-{i}"))),
        )
        .await?;
        let (mut fwd_owner, router) =
            ForwardOwner::bind(fwd_placement.clone(), replica.clone()).await?;
        let stop = Arc::new(Notify::new());
        let stop_task = Arc::clone(&stop);
        let fwd_task = tokio::spawn(async move {
            tokio::select! {
                _ = stop_task.notified() => {}
                result = fwd_owner.serve() => {
                    let _ = result;
                }
            }
            let report = fwd_owner.finish().await;
            assert_eq!(report.panicked, 0);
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

    // Elect voter 1 (index 0) as primary; attach AMQP edge to follower voter 3 (index 2).
    replicas[0].campaign()?.wait().await?;
    wait_for("primary elected", || {
        let status = replicas[0].driver_status();
        status.role == RaftRole::Leader
            && status.applied != 0
            && status.applied == status.observed_last
    })
    .await;

    let follower_router = routers[2].clone();
    let broker = Broker::spawn_replicated(follower_router.clone(), Handle::current());
    let handle = broker.handle();
    let tx_broker = ControlledSdkBroker {
        inner: PlacementGroupTransactionBroker::new(handle.clone(), follower_router),
    };

    // Provision ordinary queues, topic, subscriptions, SQL action, and initial seeds.
    for q in ["orders", "other", "stale-q"] {
        handle
            .submit(
                namespace.clone(),
                EntityPath::new(q)?,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await?;
    }
    handle
        .submit(
            namespace.clone(),
            EntityPath::new("events")?,
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await?;
    for sub in ["audit", "settle"] {
        handle
            .submit(
                namespace.clone(),
                EntityPath::new("events")?,
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new(sub)?,
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;
    }
    handle
        .submit(
            namespace.clone(),
            EntityPath::new("events")?.subscription(&SubscriptionName::new("audit")?)?,
            CommandKind::DeleteRule {
                name: RuleName::new("$Default")?,
            },
        )
        .await?;
    handle
        .submit(
            namespace.clone(),
            EntityPath::new("events")?.subscription(&SubscriptionName::new("audit")?)?,
            CommandKind::CreateRuleWithAction {
                name: RuleName::new("audit-tag")?,
                filter: RuleFilter::Sql(SqlRuleFilter::new("user.kind = 'tx'")),
                action: SqlRuleAction::new("SET user.tagged = 'yes'"),
            },
        )
        .await?;

    // Seed messages for receive-first ordinary peek-lock before opening any transaction.
    for (target, id) in [
        ("orders", "seed-orders"),
        ("events", "seed-sub"),
        ("stale-q", "stale-seed"),
    ] {
        handle
            .submit(
                namespace.clone(),
                EntityPath::new(target)?,
                CommandKind::Send {
                    message_id: id.into(),
                    body: id.as_bytes().to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
            )
            .await?;
    }

    let rule = SharedAccessRule::new(
        RULE,
        ResourceScope::namespace(HOST)?,
        SharedAccessKey::new(KEY)?,
        None,
        PermissionSet::SEND | PermissionSet::LISTEN,
    )?;
    let authentication = SharedAccessAuthentication::new(SharedAccessPolicy::new([rule])?, HOST)?
        .with_authorization_timeout(Duration::from_secs(20));
    let CertifiedKey { cert, key_pair } =
        generate_simple_self_signed(vec![String::from("localhost")])?;
    let tls = protocol_amqp::tls_server_config(
        cert.pem().as_bytes(),
        key_pair.serialize_pem().as_bytes(),
    )?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let port = socket.local_addr()?.port();
    let mut service = AmqpListener::new(tx_broker, namespace.clone())
        .with_tls(tls)
        .with_shared_access_authentication(authentication)
        .with_placement_group_transactions()
        .into_tcp_service(socket);

    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../conformance/dotnet-current");
    let output = matrix::serve(&mut service, async {
        let mut sdk = SdkRun::prepare(&source, "Switchyard.Conformance.DotNetCurrent.csproj", pin)?;
        sdk.build().await?;
        sdk.run(
            &[
                "--placement-group-transactions".into(),
                HOST.into(),
                format!("sb://localhost:{port}").into(),
                "orders".into(),
                "other".into(),
                "stale-q".into(),
                "events".into(),
                "audit".into(),
                "settle".into(),
                RULE.into(),
                KEY.into(),
            ],
            &[],
        )
        .await
    })
    .await;

    // Orderly teardown: AMQP service -> broker -> forwarders -> consensus replicas.
    service.retirement_handle().request();
    service.finish().await;
    let listener_exit = service.take_exit();
    drop(handle);
    drop(broker);

    // Ensure all 3 replicas applied the leader's full committed prefix before reopen.
    let target_applied = replicas[0].driver_status().applied;
    timeout(WAIT, async {
        while !replicas
            .iter()
            .all(|replica| replica.driver_status().applied >= target_applied)
        {
            for replica in &replicas {
                if replica.driver_status().role == RaftRole::Leader {
                    let _ = replica.tick().unwrap().wait().await;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out: all three replicas applied committed prefix");

    for stop in forward_stops {
        stop.notify_one();
    }
    for task in forward_tasks {
        timeout(WAIT, task).await??;
    }
    for replica in &replicas {
        replica.retire();
    }
    let mut closed_owners = Vec::with_capacity(3);
    for task in owners {
        let owner = timeout(WAIT, task).await??;
        assert!(owner.error().is_none(), "owner error: {:?}", owner.error());
        closed_owners.push(owner.into_closed().ok().expect("finished owner closes"));
    }

    // Reopen every Fjall replica in place to prove full F2/F0/F1/domain recovery.
    for closed in closed_owners {
        let (mut reopened, replica) = closed.reopen().await?;
        replica.retire();
        reopened.run().await;
        assert!(
            reopened.error().is_none(),
            "reopened owner error: {:?}",
            reopened.error()
        );
    }

    let verified = output?;
    println!(
        "SDK_PIN_VERIFIED {} {}",
        pin.selector(),
        serde_json::to_string(&verified.packages)?
    );
    println!(
        "SDK_CUSTODY_VERIFIED {}",
        serde_json::to_string(&verified.records)?
    );
    let stdout = String::from_utf8_lossy(&verified.output.stdout);
    println!("SDK_CHILD_STDOUT\n{stdout}");
    println!(
        "SDK_CHILD_STDERR\n{}",
        String::from_utf8_lossy(&verified.output.stderr)
    );
    if !stdout.lines().any(|line| {
        line == "SDK_PLACEMENT_GROUP_TRANSACTIONS_VERIFIED commit=multi-entity rollback=1-send poisoned=marked-schedule unmarked=schedule refused=batch-envelope,stale-complete"
    }) {
        return Err("pinned SDK did not emit expected placement-group verification line".into());
    }
    if !matches!(
        listener_exit,
        Some(protocol_amqp::AmqpListenerExit::Complete(Ok(())))
    ) {
        return Err("unexpected AMQP listener exit during placement-group SDK run".into());
    }

    // Verify exact durable post-reopen state across ALL three Fjall replicas!
    for slot in 0..3 {
        verify_reopened_replica(directory.path().join(format!("store-{slot}")), &namespace)?;
    }
    drop(lease);
    println!(
        "SDK_PLACEMENT_GROUP_STORE_VERIFIED pin={} replicas=3",
        pin.selector()
    );
    Ok(())
}

fn verify_reopened_replica(path: impl AsRef<Path>, namespace: &NamespaceName) -> TestResult {
    let store = ConsensusFjallStore::open(path)?;
    let mirror = MemoryStore::default();
    let mut cursor = Vec::new();
    loop {
        let page = store.scan_from(b"", &cursor, 64)?;
        if page.is_empty() {
            break;
        }
        let last_key = page.last().expect("non-empty page").0.clone();
        let mut batch = WriteBatch::default();
        for (k, v) in page {
            if !k.starts_with(&[0xF2]) {
                batch.push_put(k, v);
            }
        }
        if !batch.is_empty() {
            mirror.apply(batch)?;
        }
        cursor = last_key;
        cursor.push(0);
    }

    let machine = StateMachine::new(mirror);
    let orders = EntityPath::new("orders")?;
    let other = EntityPath::new("other")?;
    let stale_q = EntityPath::new("stale-q")?;
    let audit = EntityPath::new("events")?.subscription(&SubscriptionName::new("audit")?)?;
    let settle = EntityPath::new("events")?.subscription(&SubscriptionName::new("settle")?)?;

    // 1. `orders`: seed-orders completed (absent), unmarked schedule persisted (1 scheduled row),
    //    marked schedule absent!
    if machine
        .message(namespace, &orders, SequenceNumber::new(1))?
        .is_some()
    {
        return Err("seed-orders was not removed by committed atomic transaction".into());
    }
    let scheduled = machine.scheduled_sequences(namespace, &orders, 8)?;
    if scheduled.len() != 1 {
        return Err(
            format!("expected 1 unmarked scheduled row on orders, got {scheduled:?}").into(),
        );
    }
    let sched_msg = machine
        .message(namespace, &orders, scheduled[0])?
        .ok_or("missing unmarked scheduled message row")?;
    if sched_msg.message_id != "sdk-unmarked-sched" {
        return Err(format!("unexpected scheduled message_id: {}", sched_msg.message_id).into());
    }

    // 2. `other`: ONLY `sdk-tx-other` (exact AMQP envelope preserved); rolled-back and
    //    rollback-only-poisoned sends must be completely absent!
    let other_ready = machine.ready_sequences(namespace, &other, 8)?;
    if other_ready != [SequenceNumber::new(1)] {
        return Err(format!("unexpected ready sequences on other: {other_ready:?}").into());
    }
    verify_sdk_envelope(
        &machine,
        namespace,
        &other,
        SequenceNumber::new(1),
        "sdk-tx-other",
        "other",
        false,
    )?;

    // 3. `events/subscriptions/audit`: `sdk-tx-topic` with SQL action overlay `tagged="yes"`.
    let audit_ready = machine.ready_sequences(namespace, &audit, 8)?;
    if audit_ready.len() != 1 {
        return Err(format!("unexpected ready sequences on audit: {audit_ready:?}").into());
    }
    verify_sdk_envelope(
        &machine,
        namespace,
        &audit,
        audit_ready[0],
        "sdk-tx-topic",
        "tx",
        true,
    )?;

    // 4. `events/subscriptions/settle`: `seed-sub` completed (absent), `sdk-tx-topic` present.
    let settle_ready = machine.ready_sequences(namespace, &settle, 8)?;
    if settle_ready.len() != 1 {
        return Err(format!("unexpected ready sequences on settle: {settle_ready:?}").into());
    }
    let settle_msg = machine
        .message(namespace, &settle, settle_ready[0])?
        .ok_or("missing settle message")?;
    if settle_msg.message_id != "sdk-tx-topic" {
        return Err(format!(
            "expected sdk-tx-topic on settle, got {}",
            settle_msg.message_id
        )
        .into());
    }

    // 5. `stale-q`: `stale-seed` still present (non-fallback rejection left it unsettled).
    let stale_msg = machine
        .message(namespace, &stale_q, SequenceNumber::new(1))?
        .ok_or("stale-seed disappeared despite non-fallback rejection")?;
    if stale_msg.message_id != "stale-seed" {
        return Err(format!("unexpected stale-q message_id: {}", stale_msg.message_id).into());
    }
    Ok(())
}

fn verify_sdk_envelope(
    machine: &StateMachine<MemoryStore>,
    namespace: &NamespaceName,
    entity: &EntityPath,
    sequence: SequenceNumber,
    expected_id: &str,
    expected_kind: &str,
    expect_tagged_overlay: bool,
) -> TestResult {
    let original = machine
        .message(namespace, entity, sequence)?
        .ok_or("committed SDK message missing")?;
    let envelope = original.envelope.ok_or("missing AMQP envelope")?;
    let raw = decode_stored_message(envelope.as_bytes())?;
    let header = raw.header.ok_or("missing AMQP header")?;
    let properties = raw.properties.ok_or("missing AMQP properties")?;
    if original.message_id != expected_id
        || raw.body != Body::Data(vec![vec![0, 255, 83, 87].into()])
        || !header.durable
        || header.priority != 7
        || properties.message_id != Some(MessageId::from(expected_id))
        || properties.correlation_id != Some(MessageId::from(format!("correlation-{expected_id}")))
        || properties.subject.as_deref() != Some("placement.transaction")
        || properties.content_type != Some(Symbol::from("application/octet-stream"))
        || properties.content_encoding != Some(Symbol::from("binary"))
        || properties.user_id != Some(vec![1, 0, 255].into())
    {
        return Err(format!("changed AMQP envelope on {expected_id}").into());
    }
    let application = raw
        .application_properties
        .ok_or("missing application properties")?;
    let id_val = Value::String(expected_id.to_owned());
    let kind_val = Value::String(expected_kind.to_owned());
    if application.get("phase") != Some(&id_val)
        || application.get("kind") != Some(&kind_val)
        || application.get("attempt") != Some(&Value::Int(7))
        || raw
            .delivery_annotations
            .as_ref()
            .and_then(|map| map.get(&"x-switchyard-group-delivery".into()))
            != Some(&id_val)
        || raw
            .message_annotations
            .as_ref()
            .and_then(|map| map.get(&"x-switchyard-group-message".into()))
            != Some(&id_val)
        || raw
            .footer
            .as_ref()
            .and_then(|map| map.get(&"x-switchyard-group-footer".into()))
            != Some(&id_val)
    {
        return Err(format!("changed properties/annotations/footer on {expected_id}").into());
    }
    if expect_tagged_overlay {
        let tagged = envelope
            .overlay()
            .iter()
            .find(|prop| prop.name.as_str() == "tagged");
        if tagged.map(|prop| prop.value.as_slice()) != Some(&[0xA1, 3, b'y', b'e', b's'][..]) {
            return Err(format!("missing SQL action overlay tagged=yes: {tagged:?}").into());
        }
    } else if !envelope.overlay().is_empty() {
        return Err(format!("unexpected overlay on {expected_id}").into());
    }
    Ok(())
}
