//! End-to-end AMQP wire, management, authorization, and replicated Fjall
//! qualification for #537 / V17 immutable placement-group transactions.
#![cfg(target_os = "linux")]
#![cfg_attr(test, recursion_limit = "256")]

#[path = "local_replicated_server/endpoints.rs"]
mod endpoints;
#[path = "../src/test_deadline.rs"]
mod test_deadline;

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use amqp::{
    Accepted, AnnotationKey, ApplicationProperties, Array, Attach, Begin, Body, Close,
    DeliveryState, Detach, Disposition, Fields, Flow, Frame, Message, MessageAnnotations, Open,
    OrderedMap, Outcome, Performative, Properties, ProtocolHeader, ReceiverSettleMode, Released,
    Role, SaslCode, SaslInit, SaslPerformative, SenderSettleMode, Source, Symbol, Target, Transfer,
    Uuid, Value, decode_message, encode_message, read_protocol_header, read_transaction_frame,
    transaction::{
        Control, Coordinator, Declared, LOCAL_TRANSACTIONS, MULTIPLE_SESSION_TRANSACTIONS,
        MULTIPLE_TRANSACTION_SESSIONS, TransactionId, TransactionalState,
    },
    write_frame, write_protocol_header,
};
use auth::{PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule};
use base64::{Engine, engine::general_purpose::STANDARD};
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
    PlacementBoundAuthority, PlacementGroupTransaction, PlacementTransactionOperation, QueueConfig,
    RuleFilter, RuleName, SequenceNumber, SqlRuleAction, SqlRuleFilter, StateMachine,
    SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig, TransactionPlacement,
    TransactionTargetRole,
};
use hmac::{Hmac, Mac};
use protocol_amqp::{
    AmqpListener, AmqpListenerExit, AmqpListenerRetirement, Broker as AmqpBroker, BrokerRejection,
    ManagedConnectionActor, RequestControl, SharedAccessAuthentication,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{
    ClientConfig, RootCertStore,
    crypto::ring,
    pki_types::{CertificateDer, ServerName},
    version::{TLS12, TLS13},
};
use server::{
    Broker, DEFAULT_REPLICATED_REQUEST_TIMEOUT, LocalProposer, ManualClock,
    PlacementGroupTransactionBroker, with_request_control,
};
use sha2::Sha256;
use storage::{ConsensusBackend, ConsensusFjallStore, MemoryStore, StateStore, WriteBatch};
use tokio::{
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::Notify,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use url::form_urlencoded::byte_serialize;

use endpoints::EndpointLease;
use test_deadline::WAIT;

const HOST: &str = "tenant.servicebus.windows.net";
const KEY: &str = "placement-transaction-fixture-key";
const COORDINATOR: u32 = 0;

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn entity(name: &str) -> EntityPath {
    EntityPath::new(name).unwrap()
}

fn sub_name(name: &str) -> SubscriptionName {
    SubscriptionName::new(name).unwrap()
}

fn sas_token(rule: &str, audience: &str, expiry: u64) -> String {
    let encoded_resource: String = byte_serialize(audience.as_bytes()).collect();
    let input = format!("{encoded_resource}\n{expiry}");
    let mut hmac = Hmac::<Sha256>::new_from_slice(KEY.as_bytes()).unwrap();
    hmac.update(input.as_bytes());
    let signature = STANDARD.encode(hmac.finalize().into_bytes());
    let encoded_signature: String = byte_serialize(signature.as_bytes()).collect();
    format!(
        "SharedAccessSignature sr={encoded_resource}&sig={encoded_signature}&se={expiry}&skn={rule}"
    )
}

fn expiry_after(seconds: u64) -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + seconds
}

fn plain_message(id: &str, body: &[u8]) -> Vec<u8> {
    encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(id.to_owned().into()),
                ..Properties::default()
            })
            .body(Body::Data(vec![body.to_vec().into()]))
            .build(),
    )
    .unwrap()
}

fn message_with_props(id: &str, body: &[u8], kind_value: &str) -> Vec<u8> {
    encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(id.to_owned().into()),
                ..Properties::default()
            })
            .application_properties(
                ApplicationProperties::builder()
                    .insert("kind", String::from(kind_value))
                    .build(),
            )
            .body(Body::Data(vec![body.to_vec().into()]))
            .build(),
    )
    .unwrap()
}

fn message_with_annotation(id: &str, key: &str, value: Value) -> Vec<u8> {
    let mut annotations = MessageAnnotations::default();
    annotations.insert(AnnotationKey::from(key), value);
    encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(id.to_owned().into()),
                ..Properties::default()
            })
            .message_annotations(annotations)
            .body(Body::Data(vec![b"annotated".to_vec().into()]))
            .build(),
    )
    .unwrap()
}

fn message_with_session(id: &str, session: &str) -> Vec<u8> {
    encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(id.to_owned().into()),
                group_id: Some(session.to_owned()),
                ..Properties::default()
            })
            .body(Body::Data(vec![b"session".to_vec().into()]))
            .build(),
    )
    .unwrap()
}

/// Thin test wrapper around `PlacementGroupTransactionBroker` that can simulate
/// a stale entity binding on `validate_transaction_target` (for testing the
/// non-fallback `amqp:transaction:rollback` Complete mapping on a replicated
/// broker whose runtime does not activate entity retirement).
#[derive(Clone)]
struct ControlledPlacementBroker {
    inner: PlacementGroupTransactionBroker,
    force_stale_complete: Arc<AtomicBool>,
}

impl AmqpBroker for ControlledPlacementBroker {
    fn for_managed_connection(&self, actor: ManagedConnectionActor) -> Self {
        Self {
            inner: self.inner.for_managed_connection(actor),
            force_stale_complete: Arc::clone(&self.force_stale_complete),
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
        if self.force_stale_complete.load(Ordering::SeqCst)
            && matches!(
                role,
                TransactionTargetRole::QueueSettle | TransactionTargetRole::SubscriptionSettle
            )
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

struct ReplicatedAmqpCluster {
    _lease: EndpointLease,
    directory: tempfile::TempDir,
    identity: ConsensusIdentity,
    replicas: [PrimaryReplica; 3],
    owners: Vec<JoinHandle<PrimaryOwner>>,
    forward_stops: Vec<Arc<Notify>>,
    forward_tasks: Vec<JoinHandle<()>>,
    broker: Option<Broker>,
    follower_router: PrimaryRouter,
    force_stale_complete: Arc<AtomicBool>,
    address: SocketAddr,
    certificate: CertificateDer<'static>,
    retirement: AmqpListenerRetirement,
    listener: Option<JoinHandle<AmqpListenerExit>>,
}

impl ReplicatedAmqpCluster {
    async fn start() -> Self {
        let lease = EndpointLease::reserve().expect("reserve loopback endpoints");
        let addrs = lease.addresses();
        let directory = tempfile::tempdir().unwrap();
        let identity = ConsensusIdentity::new(
            "amqp-tx-group-537".into(),
            "group-one".into(),
            namespace(),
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
        )
        .unwrap();
        let fwd_placement =
            ForwardPlacement::new(identity.clone(), [addrs[3], addrs[4], addrs[5]]).unwrap();
        let now_ms = Arc::new(AtomicU64::new(10_000));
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

        for i in 0..3 {
            let clock_ref = Arc::clone(&now_ms);
            let clock = PrimaryClock::new(
                move || Timestamp::from_millis(clock_ref.fetch_add(1, Ordering::SeqCst)),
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
            .await
            .unwrap();
            let (mut fwd_owner, router) =
                ForwardOwner::bind(fwd_placement.clone(), replica.clone())
                    .await
                    .unwrap();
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

        // Elect replica 0 as primary; serve AMQP through follower replica 2.
        replicas[0].campaign().unwrap().wait().await.unwrap();
        wait_for("primary elected", || {
            let status = replicas[0].driver_status();
            status.role == RaftRole::Leader
                && status.applied != 0
                && status.applied == status.observed_last
        })
        .await;

        let follower_router: PrimaryRouter = routers[2].clone();
        let broker = Broker::spawn_replicated(follower_router.clone(), Handle::current());
        let force_stale_complete = Arc::new(AtomicBool::new(false));
        let tx_broker = ControlledPlacementBroker {
            inner: PlacementGroupTransactionBroker::new(broker.handle(), follower_router.clone()),
            force_stale_complete: Arc::clone(&force_stale_complete),
        };

        let key = || SharedAccessKey::new(KEY).unwrap();
        let policy = SharedAccessPolicy::new([
            SharedAccessRule::new(
                "client",
                ResourceScope::namespace(HOST).unwrap(),
                key(),
                None,
                PermissionSet::SEND | PermissionSet::LISTEN,
            )
            .unwrap(),
            SharedAccessRule::new(
                "topic-send-only",
                ResourceScope::entity(HOST, "events").unwrap(),
                key(),
                None,
                PermissionSet::SEND,
            )
            .unwrap(),
            SharedAccessRule::new(
                "orders-all",
                ResourceScope::entity(HOST, "orders").unwrap(),
                key(),
                None,
                PermissionSet::SEND | PermissionSet::LISTEN,
            )
            .unwrap(),
            SharedAccessRule::new(
                "other-send",
                ResourceScope::entity(HOST, "other").unwrap(),
                key(),
                None,
                PermissionSet::SEND,
            )
            .unwrap(),
        ])
        .unwrap();
        let authentication = SharedAccessAuthentication::new(policy, HOST)
            .unwrap()
            .with_authorization_timeout(Duration::from_secs(20));

        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec![String::from("localhost")]).unwrap();
        let tls = protocol_amqp::tls_server_config(
            cert.pem().as_bytes(),
            key_pair.serialize_pem().as_bytes(),
        )
        .unwrap();

        let socket = TcpListener::bind(addrs[6]).await.unwrap();
        let address = socket.local_addr().unwrap();
        let mut service = AmqpListener::new(tx_broker, namespace())
            .with_tls(tls)
            .with_shared_access_authentication(authentication)
            .with_placement_group_transactions()
            .into_tcp_service(socket);
        let retirement = service.retirement_handle();
        let listener = tokio::spawn(async move {
            service.serve().await;
            service.finish().await;
            service.take_exit().expect("listener exit")
        });

        Self {
            _lease: lease,
            directory,
            identity,
            replicas: replicas.try_into().ok().unwrap(),
            owners,
            forward_stops,
            forward_tasks,
            broker: Some(broker),
            follower_router,
            force_stale_complete,
            address,
            certificate: cert.der().clone(),
            retirement,
            listener: Some(listener),
        }
    }

    async fn apply(&self, path: &str, kind: CommandKind) -> CommandOutcome {
        self.broker
            .as_ref()
            .unwrap()
            .handle()
            .submit(namespace(), entity(path), kind)
            .await
            .unwrap()
    }

    async fn wait_all_applied(&self) {
        let target = self.replicas[0].driver_status().applied;
        timeout(WAIT, async {
            while !self
                .replicas
                .iter()
                .all(|replica| replica.driver_status().applied >= target)
            {
                for replica in &self.replicas {
                    if replica.driver_status().role == RaftRole::Leader {
                        let _ = replica.tick().unwrap().wait().await;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out: replicas applied");
    }

    async fn stop_and_verify_reopen(mut self) -> MemoryStore {
        self.retirement.request();
        let exit = timeout(WAIT, self.listener.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(exit, AmqpListenerExit::Complete(Ok(()))));
        drop(self.broker.take());
        self.wait_all_applied().await;
        for stop in self.forward_stops.drain(..) {
            stop.notify_one();
        }
        for task in self.forward_tasks.drain(..) {
            timeout(WAIT, task).await.unwrap().unwrap();
        }
        for replica in &self.replicas {
            replica.retire();
        }
        for running in self.owners.drain(..) {
            let owner = timeout(WAIT, running).await.unwrap().unwrap();
            assert!(owner.error().is_none(), "owner error: {:?}", owner.error());
            // Reopen each Fjall store via PrimaryOwner::into_closed().reopen() to verify F2/F0/F1!
            let closed = owner.into_closed().ok().expect("close owner");
            let (mut reopened, replica) = closed.reopen().await.unwrap();
            replica.retire();
            reopened.run().await;
            assert!(reopened.error().is_none());
        }
        // Snapshot replica 0's domain rows into a MemoryStore for inspection.
        let store = ConsensusFjallStore::open(self.directory.path().join("store-0")).unwrap();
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
        let _ = &self.identity;
        mirror
    }
}

struct Wire {
    stream: TlsStream<TcpStream>,
    next_id: u32,
    transfer_count: u32,
    recv_counts: HashMap<(u16, u32), u32>,
}

impl Wire {
    async fn connect_tls(
        address: SocketAddr,
        cert: &CertificateDer<'static>,
    ) -> TlsStream<TcpStream> {
        let mut roots = RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_protocol_versions(&[&TLS13, &TLS12])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tcp = timeout(WAIT, TcpStream::connect(address))
            .await
            .unwrap()
            .unwrap();
        timeout(
            WAIT,
            TlsConnector::from(Arc::new(config))
                .connect(ServerName::try_from("localhost").unwrap(), tcp),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn connect_plain(
        address: SocketAddr,
        cert: &CertificateDer<'static>,
        rule: &str,
    ) -> Self {
        let init = SaslInit {
            mechanism: Symbol::from("PLAIN"),
            hostname: Some(HOST.into()),
            initial_response: Some(format!("\0{rule}\0{KEY}").into_bytes().into()),
        };
        Self::connect_with_sasl(address, cert, init).await
    }

    async fn connect_cbs(address: SocketAddr, cert: &CertificateDer<'static>) -> Self {
        let init = SaslInit {
            mechanism: Symbol::from("ANONYMOUS"),
            hostname: Some(HOST.into()),
            initial_response: None,
        };
        Self::connect_with_sasl(address, cert, init).await
    }

    async fn connect_with_sasl(
        address: SocketAddr,
        cert: &CertificateDer<'static>,
        init: SaslInit,
    ) -> Self {
        let mut stream = Self::connect_tls(address, cert).await;
        write_protocol_header(&mut stream, ProtocolHeader::SASL)
            .await
            .unwrap();
        assert_eq!(
            read_protocol_header(&mut stream).await.unwrap(),
            ProtocolHeader::SASL
        );
        assert!(matches!(
            read_transaction_frame(&mut stream).await.unwrap(),
            Frame::Sasl(SaslPerformative::Mechanisms(_))
        ));
        write_frame(&mut stream, &Frame::Sasl(SaslPerformative::Init(init)))
            .await
            .unwrap();
        let Frame::Sasl(SaslPerformative::Outcome(sasl)) =
            read_transaction_frame(&mut stream).await.unwrap()
        else {
            panic!("expected SASL outcome");
        };
        assert_eq!(sasl.code, SaslCode::Ok);
        write_protocol_header(&mut stream, ProtocolHeader::AMQP)
            .await
            .unwrap();
        assert_eq!(
            read_protocol_header(&mut stream).await.unwrap(),
            ProtocolHeader::AMQP
        );
        let mut wire = Self {
            stream,
            next_id: 0,
            transfer_count: 0,
            recv_counts: HashMap::new(),
        };
        wire.write(
            0,
            Performative::Open(Open::new("tx-group-537-test")),
            Vec::new(),
        )
        .await;
        let (Performative::Open(_), _) = wire.read(0).await else {
            panic!("expected Open");
        };
        wire.begin(0).await;
        wire
    }

    async fn begin(&mut self, channel: u16) {
        self.write(channel, Performative::Begin(Begin::default()), Vec::new())
            .await;
        assert!(matches!(self.read(channel).await.0, Performative::Begin(_)));
    }

    async fn write(&mut self, channel: u16, performative: Performative, payload: Vec<u8>) {
        timeout(
            WAIT,
            write_frame(
                &mut self.stream,
                &Frame::Amqp {
                    channel,
                    performative: Some(performative),
                    payload,
                },
            ),
        )
        .await
        .unwrap()
        .unwrap();
    }

    async fn read(&mut self, expected_channel: u16) -> (Performative, Vec<u8>) {
        timeout(WAIT, async {
            loop {
                match read_transaction_frame(&mut self.stream).await.unwrap() {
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
                        return (performative, payload);
                    }
                    frame => panic!("unexpected frame {frame:?}"),
                }
            }
        })
        .await
        .expect("AMQP frame")
    }

    #[expect(clippy::too_many_arguments)]
    async fn attach_with_properties(
        &mut self,
        channel: u16,
        handle: u32,
        name: String,
        source: Option<Source>,
        target: Option<Target>,
        role: Role,
        properties: Option<Fields>,
    ) -> Attach {
        let sender = role == Role::Sender;
        self.write(
            channel,
            Performative::Attach(Box::new(Attach {
                name,
                handle,
                role,
                source,
                target,
                snd_settle_mode: SenderSettleMode::Unsettled,
                rcv_settle_mode: if sender {
                    ReceiverSettleMode::First
                } else {
                    ReceiverSettleMode::Second
                },
                initial_delivery_count: sender.then_some(0),
                unsettled: None,
                incomplete_unsettled: false,
                max_message_size: None,
                offered_capabilities: None,
                desired_capabilities: None,
                properties,
            })),
            Vec::new(),
        )
        .await;
        let (Performative::Attach(response), _) = self.read(channel).await else {
            panic!("expected Attach");
        };
        assert_eq!(response.handle, handle);
        *response
    }

    async fn attach(
        &mut self,
        channel: u16,
        handle: u32,
        source: Option<Source>,
        target: Option<Target>,
        role: Role,
    ) -> Attach {
        self.attach_with_properties(
            channel,
            handle,
            format!("link-{channel}-{handle}"),
            source,
            target,
            role,
            None,
        )
        .await
    }

    async fn cbs_put_token(
        &mut self,
        channel: u16,
        req_handle: u32,
        resp_handle: u32,
        audience: &str,
        token: String,
    ) {
        let reply_to = format!("cbs-reply-{req_handle}");
        self.attach(
            channel,
            req_handle,
            None,
            Some(Target::new(protocol_amqp::CBS_NODE)),
            Role::Sender,
        )
        .await;
        self.attach(
            channel,
            resp_handle,
            Some(Source::new(protocol_amqp::CBS_NODE)),
            Some(Target::new(&reply_to)),
            Role::Receiver,
        )
        .await;
        self.flow(channel, resp_handle, 4).await;
        let msg = encode_message(
            &Message::builder()
                .properties(Properties {
                    message_id: Some(format!("cbs-{req_handle}").into()),
                    reply_to: Some(reply_to),
                    ..Properties::default()
                })
                .application_properties(
                    ApplicationProperties::builder()
                        .insert("operation", String::from("put-token"))
                        .insert("type", String::from("servicebus.windows.net:sastoken"))
                        .insert("name", audience.to_owned())
                        .build(),
                )
                .body(Body::Value(Value::String(token)))
                .build(),
        )
        .unwrap();
        let delivery = self.transfer(channel, req_handle, msg, None, 0).await;
        assert_accepted(self.disposition(channel, Role::Receiver, delivery).await);
        let (Performative::Transfer(reply_transfer), reply_payload) = self.read(channel).await
        else {
            panic!("expected CBS response transfer");
        };
        let reply = decode_message(&reply_payload).unwrap();
        let status = reply
            .application_properties
            .as_ref()
            .and_then(|props| props.get("status-code"));
        assert_eq!(status, Some(&Value::Int(202)));
        self.accept_received(channel, reply_transfer.delivery_id.unwrap())
            .await;
        self.detach(channel, req_handle).await;
        self.detach(channel, resp_handle).await;
    }

    async fn coordinator(&mut self) -> Attach {
        self.attach(
            0,
            COORDINATOR,
            None,
            Some(Target::coordinator(Coordinator::default())),
            Role::Sender,
        )
        .await
    }

    async fn coordinator_ok(&mut self) {
        let response = self.coordinator().await;
        let capabilities = response
            .target
            .as_ref()
            .and_then(Target::as_coordinator)
            .and_then(Coordinator::capabilities)
            .expect("coordinator capabilities");
        assert_eq!(
            capabilities.as_slice(),
            &[
                Symbol::from(LOCAL_TRANSACTIONS),
                Symbol::from(MULTIPLE_SESSION_TRANSACTIONS),
                Symbol::from(MULTIPLE_TRANSACTION_SESSIONS),
            ]
        );
    }

    async fn sender(&mut self, channel: u16, handle: u32, address: &str) {
        self.attach(
            channel,
            handle,
            None,
            Some(Target::new(address)),
            Role::Sender,
        )
        .await;
    }

    async fn receiver(&mut self, channel: u16, handle: u32, address: &str) {
        self.attach(
            channel,
            handle,
            Some(Source::new(address)),
            None,
            Role::Receiver,
        )
        .await;
    }

    async fn flow(&mut self, channel: u16, handle: u32, credit: u32) {
        let delivery_count = self
            .recv_counts
            .get(&(channel, handle))
            .copied()
            .unwrap_or(0);
        self.write(
            channel,
            Performative::Flow(Flow {
                handle: Some(handle),
                delivery_count: Some(delivery_count),
                link_credit: Some(credit),
                incoming_window: 2048,
                outgoing_window: 2048,
                next_outgoing_id: self.transfer_count,
                ..Flow::default()
            }),
            Vec::new(),
        )
        .await;
    }

    async fn recv_one(&mut self, channel: u16, handle: u32) -> (u32, Vec<u8>, Option<Uuid>) {
        self.flow(channel, handle, 1).await;
        let (Performative::Transfer(transfer), payload) = self.read(channel).await else {
            panic!("expected Transfer delivery");
        };
        assert_eq!(transfer.handle, handle);
        *self.recv_counts.entry((channel, handle)).or_insert(0) += 1;
        let lock_token = transfer
            .delivery_tag
            .as_ref()
            .and_then(|tag| <[u8; 16]>::try_from(tag.as_ref()).ok())
            .map(Uuid::from);
        (transfer.delivery_id.unwrap(), payload, lock_token)
    }

    async fn accept_received(&mut self, channel: u16, delivery_id: u32) {
        self.write(
            channel,
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: delivery_id,
                last: None,
                settled: true,
                state: Some(DeliveryState::Accepted(Accepted)),
                batchable: false,
            }),
            Vec::new(),
        )
        .await;
    }

    async fn tx_settle(
        &mut self,
        channel: u16,
        id: &TransactionId,
        delivery_id: u32,
        outcome: Outcome,
    ) -> DeliveryState {
        self.write(
            channel,
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: delivery_id,
                last: None,
                settled: false,
                state: Some(DeliveryState::Transactional(TransactionalState {
                    id: id.clone(),
                    outcome: Some(outcome),
                })),
                batchable: false,
            }),
            Vec::new(),
        )
        .await;
        self.disposition(channel, Role::Sender, delivery_id).await
    }

    async fn transfer(
        &mut self,
        channel: u16,
        handle: u32,
        payload: Vec<u8>,
        transactional: Option<&TransactionId>,
        message_format: u32,
    ) -> u32 {
        let id = self.next_id;
        self.next_id += 1;
        self.write(
            channel,
            Performative::Transfer(Transfer {
                handle,
                delivery_id: Some(id),
                delivery_tag: Some(id.to_be_bytes().to_vec().into()),
                message_format: Some(message_format),
                settled: Some(false),
                more: false,
                rcv_settle_mode: None,
                resume: false,
                aborted: false,
                batchable: false,
                state: transactional.map(|id| {
                    DeliveryState::Transactional(TransactionalState {
                        id: id.clone(),
                        outcome: None,
                    })
                }),
            }),
            payload,
        )
        .await;
        self.transfer_count += u32::from(channel == 0);
        id
    }

    async fn stage(
        &mut self,
        channel: u16,
        handle: u32,
        id: &TransactionId,
        payload: Vec<u8>,
    ) -> DeliveryState {
        let delivery = self.transfer(channel, handle, payload, Some(id), 0).await;
        self.disposition(channel, Role::Receiver, delivery).await
    }

    async fn disposition(&mut self, channel: u16, role: Role, delivery: u32) -> DeliveryState {
        let (Performative::Disposition(disposition), _) = self.read(channel).await else {
            panic!("expected Disposition");
        };
        assert_eq!(disposition.role, role);
        assert_eq!(disposition.first, delivery);
        assert!(disposition.settled);
        disposition.state.unwrap()
    }

    async fn declare(&mut self) -> TransactionId {
        let wire = encode_message(
            &Message::builder()
                .body(Body::Value(Control::Declare.to_value()))
                .build(),
        )
        .unwrap();
        let delivery = self.transfer(0, COORDINATOR, wire, None, 0).await;
        let DeliveryState::Declared(Declared { id }) =
            self.disposition(0, Role::Receiver, delivery).await
        else {
            panic!("expected Declared");
        };
        id
    }

    async fn discharge(&mut self, id: &TransactionId, fail: bool) -> DeliveryState {
        let wire = encode_message(
            &Message::builder()
                .body(Body::Value(
                    Control::Discharge {
                        id: id.clone(),
                        fail,
                    }
                    .to_value(),
                ))
                .build(),
        )
        .unwrap();
        let delivery = self.transfer(0, COORDINATOR, wire, None, 0).await;
        self.disposition(0, Role::Receiver, delivery).await
    }

    async fn detach(&mut self, channel: u16, handle: u32) {
        self.write(
            channel,
            Performative::Detach(Detach {
                handle,
                closed: true,
                error: None,
            }),
            Vec::new(),
        )
        .await;
        assert!(matches!(
            self.read(channel).await.0,
            Performative::Detach(_)
        ));
    }

    async fn close(mut self) {
        self.write(0, Performative::Close(Close::default()), Vec::new())
            .await;
        assert!(matches!(self.read(0).await.0, Performative::Close(_)));
    }
}

fn assert_staged(state: DeliveryState, id: &TransactionId) {
    assert_eq!(
        state,
        DeliveryState::Transactional(TransactionalState {
            id: id.clone(),
            outcome: Some(Outcome::Accepted(Accepted)),
        })
    );
}

fn assert_accepted(state: DeliveryState) {
    assert_eq!(state, DeliveryState::Accepted(Accepted));
}

fn assert_rejected(state: DeliveryState, expected_condition: &str) {
    let rejected = match state {
        DeliveryState::Rejected(rejected)
        | DeliveryState::Transactional(TransactionalState {
            outcome: Some(Outcome::Rejected(rejected)),
            ..
        }) => rejected,
        other => panic!("expected Rejected, got {other:?}"),
    };
    assert_eq!(
        rejected.error.unwrap().condition.as_symbol().as_str(),
        expected_condition
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_placement_group_transactions_over_tls_cbs_and_reopen() {
    let cluster = ReplicatedAmqpCluster::start().await;

    // Create entities: queues `orders`, `other`; topic `events` with subscription `audit` + SQL action.
    cluster
        .apply(
            "orders",
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await;
    cluster
        .apply(
            "other",
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await;
    cluster
        .apply(
            "events",
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await;
    cluster
        .apply(
            "events",
            CommandKind::CreateSubscription {
                name: sub_name("audit"),
                config: SubscriptionConfig::default(),
            },
        )
        .await;
    cluster
        .apply(
            "events/subscriptions/audit",
            CommandKind::DeleteRule {
                name: RuleName::new("$Default").unwrap(),
            },
        )
        .await;
    cluster
        .apply(
            "events/subscriptions/audit",
            CommandKind::CreateRuleWithAction {
                name: RuleName::new("audit-tag").unwrap(),
                filter: RuleFilter::Sql(SqlRuleFilter::new("user.kind = 'tx'")),
                action: SqlRuleAction::new("SET user.tagged = 'yes'"),
            },
        )
        .await;

    // Seed initial messages on `orders` and `events/subscriptions/audit` (via matching topic send).
    cluster
        .apply(
            "orders",
            CommandKind::Send {
                message_id: "seed-orders".into(),
                body: b"seed-orders".to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
        .await;
    cluster
        .apply(
            "events",
            CommandKind::SendContent {
                content: domain::MessageContent::AmqpTextIds(message_with_props(
                    "seed-audit",
                    b"seed-audit",
                    "tx",
                )),
            },
        )
        .await;

    // 1. Receive-first CBS/attach/declare order + atomic multi-entity commit.
    let mut client = Wire::connect_cbs(cluster.address, &cluster.certificate).await;
    let ns_audience = format!("amqps://{HOST}");
    client
        .cbs_put_token(
            0,
            100,
            101,
            &ns_audience,
            sas_token("client", &ns_audience, expiry_after(120)),
        )
        .await;
    // Receive-first: attach receivers BEFORE coordinator & senders!
    client.receiver(0, 1, "orders").await;
    client.receiver(0, 2, "events/Subscriptions/audit").await;
    let (orders_deliv, _, _) = client.recv_one(0, 1).await;
    let (sub_deliv, _, _) = client.recv_one(0, 2).await;

    client.coordinator_ok().await;
    let tx1 = client.declare().await;
    client.begin(1).await;
    client.sender(1, 10, "other").await;
    client.sender(1, 11, "events").await;

    assert_staged(
        client
            .stage(1, 10, &tx1, plain_message("committed-other", b"ok-other"))
            .await,
        &tx1,
    );
    assert_staged(
        client
            .stage(
                1,
                11,
                &tx1,
                message_with_props("committed-topic", b"ok-topic", "tx"),
            )
            .await,
        &tx1,
    );
    assert_staged(
        client
            .tx_settle(0, &tx1, orders_deliv, Outcome::Accepted(Accepted))
            .await,
        &tx1,
    );
    assert_staged(
        client
            .tx_settle(0, &tx1, sub_deliv, Outcome::Accepted(Accepted))
            .await,
        &tx1,
    );
    assert_accepted(client.discharge(&tx1, false).await);

    // Outside independent connection observes committed queue message + SQL-action-overlaid topic copy!
    let mut observer = Wire::connect_plain(cluster.address, &cluster.certificate, "client").await;
    observer.receiver(0, 1, "other").await;
    let (obs_q_id, obs_q_bytes, _) = observer.recv_one(0, 1).await;
    let obs_q = decode_message(&obs_q_bytes).unwrap();
    assert_eq!(
        obs_q.properties.unwrap().message_id,
        Some("committed-other".to_owned().into())
    );
    observer.accept_received(0, obs_q_id).await;
    observer.receiver(0, 2, "events/subscriptions/audit").await;
    let (obs_s_id, obs_s_bytes, _) = observer.recv_one(0, 2).await;
    let obs_s = decode_message(&obs_s_bytes).unwrap();
    assert_eq!(
        obs_s
            .application_properties
            .as_ref()
            .and_then(|p| p.get("tagged")),
        Some(&Value::String(String::from("yes")))
    );
    observer.accept_received(0, obs_s_id).await;
    observer.close().await;

    // 2. Explicit rollback (fail = true) discards staged send cleanly.
    let tx_rb = client.declare().await;
    assert_staged(
        client
            .stage(1, 10, &tx_rb, plain_message("rolled-back-send", b"no"))
            .await,
        &tx_rb,
    );
    assert_accepted(client.discharge(&tx_rb, true).await);

    // 3. Refused transaction-marked shapes + unknown ID never poisons an active transaction.
    let active_guard = client.declare().await;
    assert_staged(
        client
            .stage(
                1,
                10,
                &active_guard,
                plain_message("survives-unknown-id", b"alive"),
            )
            .await,
        &active_guard,
    );
    let unknown_id = TransactionId::new(9_999_999u64.to_be_bytes().to_vec().into()).unwrap();
    assert_rejected(
        client
            .stage(1, 10, &unknown_id, plain_message("unknown-tx", b"x"))
            .await,
        "amqp:transaction:unknown-id",
    );

    // Batch message format (0x8001_3700) refused and marks its tx rollback-only.
    let tx_batch = client.declare().await;
    let batch_deliv = client
        .transfer(
            1,
            10,
            plain_message("batch-fmt", b"x"),
            Some(&tx_batch),
            0x8001_3700,
        )
        .await;
    assert_rejected(
        client.disposition(1, Role::Receiver, batch_deliv).await,
        "amqp:invalid-field",
    );
    assert_rejected(
        client.discharge(&tx_batch, false).await,
        "amqp:transaction:rollback",
    );

    // Session (`group-id`), scheduled, partition, and transfer-destination annotations refused.
    for bad_payload in [
        message_with_session("bad-sess", "g1"),
        message_with_annotation(
            "bad-sched",
            "x-opt-scheduled-enqueue-time",
            Value::Timestamp(99_999i64.into()),
        ),
        message_with_annotation(
            "bad-part",
            "x-opt-partition-key",
            Value::String(String::from("p1")),
        ),
        message_with_annotation(
            "bad-via",
            "com.microsoft:transfer-destination-address",
            Value::String(String::from("orders")),
        ),
    ] {
        let bad_tx = client.declare().await;
        assert_rejected(
            client.stage(1, 10, &bad_tx, bad_payload).await,
            "amqp:invalid-field",
        );
        assert_rejected(
            client.discharge(&bad_tx, false).await,
            "amqp:transaction:rollback",
        );
    }

    // Sender link carrying `com.microsoft:transfer-destination-address` attach property refuses tx send.
    let mut via_props = Fields::new();
    via_props.insert(
        Symbol::from("com.microsoft:transfer-destination-address"),
        Value::String(String::from("other")),
    );
    client
        .attach_with_properties(
            1,
            12,
            String::from("via-sender"),
            None,
            Some(Target::new("orders")),
            Role::Sender,
            Some(via_props),
        )
        .await;
    let tx_via_link = client.declare().await;
    assert_rejected(
        client
            .stage(1, 12, &tx_via_link, plain_message("via-link-send", b"no"))
            .await,
        "amqp:invalid-field",
    );
    assert_rejected(
        client.discharge(&tx_via_link, false).await,
        "amqp:transaction:rollback",
    );

    // `active_guard` was NEVER poisoned by any unknown ID or other failed transactions!
    assert_accepted(client.discharge(&active_guard, false).await);

    // 4. Management separation:
    //    (a) Flowing-scope transaction-marked schedule-message rejected BEFORE dispatch,
    //        creates zero scheduled rows, and poisons earlier staged send on same tx.
    //    (b) Unmarked (suppressed-scope) schedule-message succeeds independently.
    //    (c) Deliberately unmarked update-disposition refused with amqp:not-allowed BEFORE dispatch.
    client.begin(2).await;
    let mgmt_reply = String::from("mgmt-reply-orders");
    client.sender(2, 20, "orders/$management").await;
    client
        .attach(
            2,
            21,
            Some(Source::new("orders/$management")),
            Some(Target::new(&mgmt_reply)),
            Role::Receiver,
        )
        .await;
    client.flow(2, 21, 8).await;

    let scheduled_inner = message_with_annotation(
        "sched-1",
        "x-opt-scheduled-enqueue-time",
        Value::Timestamp(999_999i64.into()),
    );
    let mut sched_entry = OrderedMap::new();
    sched_entry.insert(
        Value::String(String::from("message")),
        Value::Binary(scheduled_inner.into()),
    );
    sched_entry.insert(
        Value::String(String::from("message-id")),
        Value::String(String::from("sched-1")),
    );
    let mut sched_body = OrderedMap::new();
    sched_body.insert(
        Value::String(String::from("messages")),
        Value::List(vec![Value::Map(sched_entry)]),
    );
    let sched_req_bytes = encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(String::from("req-sched-1").into()),
                reply_to: Some(mgmt_reply.clone()),
                ..Properties::default()
            })
            .application_properties(
                ApplicationProperties::builder()
                    .insert(
                        protocol_amqp::OPERATION_PROPERTY,
                        protocol_amqp::SCHEDULE_MESSAGE_OPERATION,
                    )
                    .build(),
            )
            .body(Body::Value(Value::Map(sched_body.clone())))
            .build(),
    )
    .unwrap();

    // (a) Transaction-marked schedule-message poisons earlier staged send.
    let tx_mgmt = client.declare().await;
    assert_staged(
        client
            .stage(
                1,
                10,
                &tx_mgmt,
                plain_message("poisoned-by-mgmt-schedule", b"no"),
            )
            .await,
        &tx_mgmt,
    );
    let marked_mgmt_deliv = client
        .transfer(2, 20, sched_req_bytes.clone(), Some(&tx_mgmt), 0)
        .await;
    assert_rejected(
        client
            .disposition(2, Role::Receiver, marked_mgmt_deliv)
            .await,
        "amqp:invalid-field",
    );
    assert_rejected(
        client.discharge(&tx_mgmt, false).await,
        "amqp:transaction:rollback",
    );

    // (b) Unmarked (suppressed-scope) schedule-message succeeds independently (status 200).
    let unmarked_sched_deliv = client.transfer(2, 20, sched_req_bytes, None, 0).await;
    assert_accepted(
        client
            .disposition(2, Role::Receiver, unmarked_sched_deliv)
            .await,
    );
    let (Performative::Transfer(sched_resp_t), sched_resp_bytes) = client.read(2).await else {
        panic!("expected schedule response");
    };
    let sched_resp = decode_message(&sched_resp_bytes).unwrap();
    assert_eq!(
        sched_resp
            .application_properties
            .as_ref()
            .and_then(|p| p.get(protocol_amqp::STATUS_CODE_PROPERTY)),
        Some(&Value::Int(200))
    );
    client
        .accept_received(2, sched_resp_t.delivery_id.unwrap())
        .await;

    // 5. Seed a message on `orders`, receive it, and verify:
    //    (a) Non-Accepted transactional disposition (Released) -> amqp:transaction:rollback (NOT not-found)
    //    (b) Stale on-link transactional Complete -> amqp:transaction:rollback (NEVER amqp:not-found!)
    //    (c) Deliberately unmarked management update-disposition -> status 400 + amqp:not-allowed
    //        BEFORE broker dispatch, leaving the message locked!
    cluster
        .apply(
            "orders",
            CommandKind::Send {
                message_id: "lock-guard-1".into(),
                body: b"stay-locked".to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
        .await;
    let (locked_deliv, _, locked_token) = client.recv_one(0, 1).await;
    let locked_token = locked_token.expect("16-byte lock token delivery tag");

    // (b) Simulate stale binding on Complete -> MUST return amqp:transaction:rollback, NEVER amqp:not-found!
    cluster.force_stale_complete.store(true, Ordering::SeqCst);
    let tx_stale = client.declare().await;
    assert_rejected(
        client
            .tx_settle(0, &tx_stale, locked_deliv, Outcome::Accepted(Accepted))
            .await,
        "amqp:transaction:rollback",
    );
    assert_rejected(
        client.discharge(&tx_stale, false).await,
        "amqp:transaction:rollback",
    );
    cluster.force_stale_complete.store(false, Ordering::SeqCst);

    // (c) Deliberately unmarked management update-disposition on the isolated #537 listener -> amqp:not-allowed!
    let mut disp_body = OrderedMap::new();
    disp_body.insert(
        Value::String(String::from(protocol_amqp::LOCK_TOKENS)),
        Value::Array(Array::from(vec![Value::Uuid(locked_token)])),
    );
    disp_body.insert(
        Value::String(String::from("disposition-status")),
        Value::String(String::from("completed")),
    );
    let disp_req_bytes = encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(String::from("req-disp-1").into()),
                reply_to: Some(mgmt_reply.clone()),
                ..Properties::default()
            })
            .application_properties(
                ApplicationProperties::builder()
                    .insert(
                        protocol_amqp::OPERATION_PROPERTY,
                        protocol_amqp::UPDATE_DISPOSITION_OPERATION,
                    )
                    .insert(protocol_amqp::ASSOCIATED_LINK_NAME_PROPERTY, "link-0-1")
                    .build(),
            )
            .body(Body::Value(Value::Map(disp_body)))
            .build(),
    )
    .unwrap();
    let unmarked_disp_deliv = client.transfer(2, 20, disp_req_bytes, None, 0).await;
    assert_accepted(
        client
            .disposition(2, Role::Receiver, unmarked_disp_deliv)
            .await,
    );
    let (Performative::Transfer(disp_resp_t), disp_resp_bytes) = client.read(2).await else {
        panic!("expected update-disposition refusal response");
    };
    let disp_resp = decode_message(&disp_resp_bytes).unwrap();
    assert_eq!(
        disp_resp
            .application_properties
            .as_ref()
            .and_then(|p| p.get(protocol_amqp::STATUS_CODE_PROPERTY)),
        Some(&Value::Int(400))
    );
    assert_eq!(
        disp_resp
            .application_properties
            .as_ref()
            .and_then(|p| p.get(protocol_amqp::ERROR_CONDITION_PROPERTY)),
        Some(&Value::Symbol(Symbol::from(protocol_amqp::NOT_ALLOWED)))
    );
    client
        .accept_received(2, disp_resp_t.delivery_id.unwrap())
        .await;

    // Seed another message and test non-Accepted transactional disposition (`Released`) -> amqp:transaction:rollback.
    cluster
        .apply(
            "orders",
            CommandKind::Send {
                message_id: "lock-guard-2".into(),
                body: b"stay-locked-2".to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
        .await;
    let (released_deliv, _, _) = client.recv_one(0, 1).await;
    let tx_rel = client.declare().await;
    assert_rejected(
        client
            .tx_settle(0, &tx_rel, released_deliv, Outcome::Released(Released))
            .await,
        "amqp:transaction:rollback",
    );
    assert_rejected(
        client.discharge(&tx_rel, false).await,
        "amqp:transaction:rollback",
    );
    client.close().await;

    // 6. Topic fanout authorization: rule with ONLY `Send` on topic `events` (NO grant on
    //    `events/subscriptions/audit`) commits transactional topic publish + fanout cleanly!
    let mut topic_only =
        Wire::connect_plain(cluster.address, &cluster.certificate, "topic-send-only").await;
    topic_only.coordinator_ok().await;
    topic_only.sender(0, 1, "events").await;
    let tx_topic = topic_only.declare().await;
    assert_staged(
        topic_only
            .stage(
                0,
                1,
                &tx_topic,
                message_with_props("topic-only-auth", b"fanout-ok", "tx"),
            )
            .await,
        &tx_topic,
    );
    assert_accepted(topic_only.discharge(&tx_topic, false).await);
    topic_only.close().await;

    // 7. Discharge-time per-explicit-target authorization check: short-lived CBS token on `other`
    //    expires before discharge -> commit refused with amqp:unauthorized-access BEFORE broker
    //    submission!
    let mut expiring = Wire::connect_cbs(cluster.address, &cluster.certificate).await;
    let orders_aud = format!("amqps://{HOST}/orders");
    let other_aud = format!("amqps://{HOST}/other");
    expiring
        .cbs_put_token(
            0,
            10,
            11,
            &orders_aud,
            sas_token("orders-all", &orders_aud, expiry_after(120)),
        )
        .await;
    expiring
        .cbs_put_token(
            0,
            12,
            13,
            &other_aud,
            sas_token("other-send", &other_aud, expiry_after(2)),
        )
        .await;
    expiring.coordinator_ok().await;
    expiring.sender(0, 1, "orders").await;
    expiring.sender(0, 2, "other").await;
    let tx_exp_auth = expiring.declare().await;
    assert_staged(
        expiring
            .stage(
                0,
                1,
                &tx_exp_auth,
                plain_message("expired-auth-orders", b"no"),
            )
            .await,
        &tx_exp_auth,
    );
    assert_staged(
        expiring
            .stage(
                0,
                2,
                &tx_exp_auth,
                plain_message("expired-auth-other", b"no"),
            )
            .await,
        &tx_exp_auth,
    );
    // Detach the `other` sender link first so expiry is tested strictly at
    // coordinator discharge rather than via an unsolicited link Detach frame.
    expiring.detach(0, 2).await;
    // Wait for `other` CBS token (2s expiry) to lapse while `orders` remains valid.
    sleep(Duration::from_millis(2_500)).await;
    assert_rejected(
        expiring.discharge(&tx_exp_auth, false).await,
        "amqp:unauthorized-access",
    );
    expiring.close().await;

    // 8. Stop cluster, reopen all 3 Fjall stores, and verify exact final durable state!
    let mirror = cluster.stop_and_verify_reopen().await;
    let machine = StateMachine::new(mirror);
    // Both `lock-guard-1` and `lock-guard-2` remained present (neither stale Complete nor unmarked update-disposition settled them).
    assert!(
        machine
            .message(&namespace(), &entity("orders"), SequenceNumber::new(1))
            .unwrap()
            .is_none(),
        "seed-orders was completed atomically"
    );
    assert_eq!(
        machine
            .message(&namespace(), &entity("orders"), SequenceNumber::new(2))
            .unwrap()
            .expect("unmarked schedule-message persisted independently")
            .message_id,
        "sched-1"
    );
    assert_eq!(
        machine
            .message(&namespace(), &entity("orders"), SequenceNumber::new(3))
            .unwrap()
            .expect("lock-guard-1 must remain uncompleted")
            .message_id,
        "lock-guard-1"
    );
    assert_eq!(
        machine
            .message(&namespace(), &entity("orders"), SequenceNumber::new(4))
            .unwrap()
            .expect("lock-guard-2 must remain uncompleted")
            .message_id,
        "lock-guard-2"
    );
    assert!(
        machine
            .message(&namespace(), &entity("orders"), SequenceNumber::new(5))
            .unwrap()
            .is_none(),
        "expired-auth-orders must not have been submitted"
    );
    // `other` received `committed-other` (seq 1, consumed by observer) + `survives-unknown-id` (seq 2);
    // zero rolled-back, poisoned, or unauthorized messages!
    assert_eq!(
        machine
            .ready_sequences(&namespace(), &entity("other"), 16)
            .unwrap(),
        vec![SequenceNumber::new(2)]
    );
    assert_eq!(
        machine
            .message(&namespace(), &entity("other"), SequenceNumber::new(2))
            .unwrap()
            .unwrap()
            .message_id,
        "survives-unknown-id"
    );
    assert!(
        machine
            .message(&namespace(), &entity("other"), SequenceNumber::new(3))
            .unwrap()
            .is_none()
    );
    // `events/subscriptions/audit` received `topic-only-auth` fanout copy cleanly.
    let audit_ready = machine
        .ready_sequences(&namespace(), &entity("events/subscriptions/audit"), 16)
        .unwrap();
    assert_eq!(audit_ready.len(), 1);
    assert_eq!(
        machine
            .message(
                &namespace(),
                &entity("events/subscriptions/audit"),
                audit_ready[0],
            )
            .unwrap()
            .unwrap()
            .message_id,
        "topic-only-auth"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_group_listener_never_falls_back_to_local_broker() {
    // A local standalone BrokerHandle supports #35 local queue transactions, NOT #537 placement-group
    // transactions (`transaction_placement() == None`). Configuring `with_placement_group_transactions`
    // MUST refuse coordinator attach rather than silently falling back to local queue transactions!
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        ManualClock::at(1_000),
    ));
    broker
        .handle()
        .submit_blocking(
            namespace(),
            entity("orders"),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .unwrap();

    let key = SharedAccessKey::new(KEY).unwrap();
    let policy = SharedAccessPolicy::new([SharedAccessRule::new(
        "client",
        ResourceScope::namespace(HOST).unwrap(),
        key,
        None,
        PermissionSet::SEND | PermissionSet::LISTEN,
    )
    .unwrap()])
    .unwrap();
    let authentication = SharedAccessAuthentication::new(policy, HOST).unwrap();
    let CertifiedKey { cert, key_pair } =
        generate_simple_self_signed(vec![String::from("localhost")]).unwrap();
    let tls = protocol_amqp::tls_server_config(
        cert.pem().as_bytes(),
        key_pair.serialize_pem().as_bytes(),
    )
    .unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let mut service = AmqpListener::new(broker.handle(), namespace())
        .with_tls(tls)
        .with_shared_access_authentication(authentication)
        .with_placement_group_transactions()
        .into_tcp_service(socket);
    let retirement = service.retirement_handle();
    let task = tokio::spawn(async move {
        service.serve().await;
        service.finish().await;
        service.take_exit().unwrap()
    });

    let mut client = Wire::connect_plain(address, cert.der(), "client").await;
    // Send a coordinator Attach frame; because `transactions` is disabled when
    // `broker.transaction_placement()` is `None`, the AMQP connection codec
    // fails closed and never returns an accepted coordinator Attach.
    client
        .write(
            0,
            Performative::Attach(Box::new(Attach {
                name: String::from("link-0-0"),
                handle: COORDINATOR,
                role: Role::Sender,
                source: None,
                target: Some(Target::coordinator(Coordinator::default())),
                snd_settle_mode: SenderSettleMode::Unsettled,
                rcv_settle_mode: ReceiverSettleMode::First,
                initial_delivery_count: Some(0),
                unsettled: None,
                incomplete_unsettled: false,
                max_message_size: None,
                offered_capabilities: None,
                desired_capabilities: None,
                properties: None,
            })),
            Vec::new(),
        )
        .await;
    let next = timeout(WAIT, read_transaction_frame(&mut client.stream))
        .await
        .unwrap();
    match next {
        Err(_) => {
            // Connection closed by the AMQP frame decoder with transactions disabled.
        }
        Ok(Frame::Amqp {
            performative: Some(Performative::Close(_)),
            ..
        }) => {}
        Ok(Frame::Amqp {
            performative: Some(Performative::Attach(attach)),
            ..
        }) => {
            assert!(
                attach.target.is_none(),
                "coordinator attach must fail closed with null target without local fallback"
            );
        }
        other => panic!("unexpected frame after refused coordinator attach: {other:?}"),
    }
    drop(client);

    retirement.request();
    let exit = timeout(WAIT, task).await.unwrap().unwrap();
    assert!(matches!(exit, AmqpListenerExit::Complete(Ok(()))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_group_broker_honors_request_control_and_shortens_lease_deadline() {
    let cluster = ReplicatedAmqpCluster::start().await;
    cluster
        .apply(
            "orders",
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )
        .await;

    let broker = PlacementGroupTransactionBroker::new(
        cluster.broker.as_ref().unwrap().handle(),
        cluster.follower_router.clone(),
    );
    let binding = broker
        .bind_entity(namespace(), entity("orders"))
        .await
        .unwrap();
    let placement = broker.transaction_placement().unwrap();
    let authority = placement.bind_authority(binding).unwrap();
    let tx = PlacementGroupTransaction::new(
        placement,
        vec![PlacementTransactionOperation::SendAmqp {
            authority: authority.clone(),
            bytes: plain_message("never-admitted", b"no"),
        }],
    )
    .unwrap();
    let loose_lease = Instant::now() + Duration::from_secs(60);
    let last_before = cluster.replicas[0].driver_status().observed_last;

    // 1. Direct pre-admission cancellation returns RequestRetired with zero admitted originals.
    let cancelled = RequestControl::new();
    assert!(cancelled.cancel_before_admission());
    assert_eq!(
        broker
            .validate_transaction_target_with_control(
                authority.clone(),
                TransactionTargetRole::QueueSend,
                cancelled.clone(),
            )
            .await,
        Err(BrokerRejection::RequestRetired)
    );
    assert_eq!(
        broker
            .submit_placement_group_transaction_with_control(
                tx.clone(),
                loose_lease,
                cancelled.clone(),
            )
            .await,
        Err(BrokerRejection::RequestRetired)
    );

    // 2. Task-local `with_request_control` propagates cancellation and expired deadlines
    //    through `protocol_amqp::Broker::{validate_transaction_target, submit_placement_group_transaction}`.
    assert_eq!(
        with_request_control(
            cancelled.clone(),
            broker.validate_transaction_target(authority.clone(), TransactionTargetRole::QueueSend),
        )
        .await,
        Err(BrokerRejection::RequestRetired)
    );
    assert_eq!(
        with_request_control(
            cancelled,
            broker.submit_placement_group_transaction(tx.clone(), loose_lease),
        )
        .await,
        Err(BrokerRejection::RequestRetired)
    );

    // 3. Even with a 60s controller lease and no explicit RequestControl deadline,
    //    `DEFAULT_REPLICATED_REQUEST_TIMEOUT` shortens the ingress-anchored ceiling so
    //    a control whose origin is older than the fixed-group ceiling fails pre-admission
    //    with `QuorumUnavailable` and zero admitted originals.
    let past_origin = Instant::now()
        .checked_sub(DEFAULT_REPLICATED_REQUEST_TIMEOUT + Duration::from_millis(50))
        .expect("monotonic clock past 3s");
    let ceiling_expired = RequestControl::from_origin(past_origin, None);
    assert_eq!(
        with_request_control(
            ceiling_expired.clone(),
            broker.validate_transaction_target(authority.clone(), TransactionTargetRole::QueueSend),
        )
        .await,
        Err(BrokerRejection::QuorumUnavailable)
    );
    assert_eq!(
        with_request_control(
            ceiling_expired,
            broker.submit_placement_group_transaction(tx.clone(), loose_lease),
        )
        .await,
        Err(BrokerRejection::QuorumUnavailable)
    );
    assert_eq!(
        cluster.replicas[0].driver_status().observed_last,
        last_before,
        "pre-admission RequestControl refusals must admit zero Raft originals"
    );

    // 4. Positive control: live RequestControl with loose 60s lease succeeds cleanly.
    let live_control = RequestControl::new();
    with_request_control(
        live_control.clone(),
        broker.validate_transaction_target(authority, TransactionTargetRole::QueueSend),
    )
    .await
    .unwrap();
    with_request_control(
        live_control.clone(),
        broker.submit_placement_group_transaction(tx, loose_lease),
    )
    .await
    .unwrap();
    assert!(
        live_control.is_admitted(),
        "live RequestControl must transition to admitted on submission"
    );

    let mirror = cluster.stop_and_verify_reopen().await;
    let machine = StateMachine::new(mirror);
    assert_eq!(
        machine
            .ready_sequences(&namespace(), &entity("orders"), 8)
            .unwrap(),
        vec![SequenceNumber::new(1)]
    );
}
