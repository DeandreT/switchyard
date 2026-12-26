//! End-to-end verification of issue #589:
//! - entity administration, AMQP/native/Atom rules, retirement, and capacity
//!   routing by selected owner profile;
//! - independent handling of both Atom SQL `$Default` rule profiles (initial
//!   SQL `$Default` on subscription create and replacing an existing actionless
//!   unparameterized SQL `$Default`) without downgrade, split write, or local
//!   fallback;
//! - exact-identity native retirement, opt-in Atom delete wrappers, and
//!   mid-retirement reopen with replacement/sibling isolation;
//! - capacity routing: absent vs configured zero usage, exact limit+usage
//!   reads, atomic over-limit fan-out/resize refusals, conservation across
//!   send/settlement/expiry/retirement + reopen, and ordinary-route
//!   pre-submission refusals.

#![cfg_attr(test, recursion_limit = "256")]

#[allow(dead_code)]
mod admin_tls;
#[cfg(target_os = "linux")]
#[path = "local_replicated_server/endpoints.rs"]
mod endpoints;
#[path = "../src/test_deadline.rs"]
mod test_deadline;

use std::{
    error::Error,
    net::SocketAddr,
    num::NonZeroU64,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::Duration,
};

use admin_api::{
    EntityAddress, EntityKind, EntityLifecycleRequest, EntityUpdateOptions, ServiceError,
    atom::{
        https::{Configuration, HttpsListener},
        queue_delete::QueueDelete,
        rules::{RuleReads, RuleWrites},
        subscription::SubscriptionDefinitions,
        subscription_delete::SubscriptionDelete,
        topic::FiniteTopicDefinitions,
        topic_delete::TopicDelete,
    },
    wire::{
        self, entity_service_client::EntityServiceClient,
        rule_create_filter::Filter as CreateFilter,
        subscription_rule_service_client::SubscriptionRuleServiceClient,
    },
};
use admin_tls::{ROOT, claims, policy, request, sign};
use amqp::{
    ApplicationProperties, Body, ClientConnection as Connection, ClientReceiver as Receiver,
    ClientSender as Sender, ClientSession as Session, Message, OrderedMap, Outcome, Properties,
    Value,
};
use auth::{JwtPolicy, ResourceScope};
use cluster::consensus::{
    ConsensusIdentity, Voter,
    driver::{
        DriverOptions, Role,
        application::ApplicationLimits,
        primary::{
            ForwardOwner, ForwardPlacement, ForwardReport, PrimaryClock, PrimaryError,
            PrimaryOwner, PrimaryReplica, PrimaryRouter,
        },
    },
};
use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, EntityBindingKind, EntityPath,
    MessageContent, MessageInput, NamespaceName, QUEUE_CAPACITY_GRANULARITY_BYTES, QueueCapacity,
    QueueConfig, QueueConfigUpdate, ReceiveMode, RuleFilter, RuleName, SequenceNumber,
    SqlRuleFilter, StateMachine, SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig,
    keys, topic_accounting::TopicLedger,
};
use protocol_amqp::{AmqpListener, AmqpListenerExit};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use serde_amqp::primitives::Symbol;
use server::{
    AdminListenerService, AdminRetirement, AdminService, AdminTlsConfig, Broker, BrokerHandle,
    Clock, LocalProposer, ManualClock, ProposeError, RequestControl, RetirementStart,
    RetirementStatus, SubmitError, TimerWorker, classify_admin_error, with_request_control,
};
use storage::{
    ConsensusFjallStore, Key, Mutation, StateStore, StorageError, StoreSnapshot, Value as StoreVal,
    WriteBatch,
};
use tempfile::TempDir;
use test_deadline::WAIT;
use testkit::{DurableProvider, StoreProvider};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tokio_rustls::TlsConnector;
use tonic::{
    Code,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const ATOM_XML: &str = "Content-Type: application/atom+xml\r\n";
const REPLACE_XML: &str = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";

const QUEUE_XML: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>",
    "<RequiresDuplicateDetection>false</RequiresDuplicateDetection>",
    "<DefaultMessageTimeToLive>PT10S</DefaultMessageTimeToLive>",
    "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
    "<MaxDeliveryCount>14</MaxDeliveryCount></QueueDescription></content></entry>",
);

const SUBSCRIPTION_TRUE_XML: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>",
    "<DefaultMessageTimeToLive>PT10S</DefaultMessageTimeToLive>",
    "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
    "<DeadLetteringOnFilterEvaluationExceptions>false</DeadLetteringOnFilterEvaluationExceptions>",
    "<MaxDeliveryCount>14</MaxDeliveryCount>",
    r#"<DefaultRuleDescription><Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="TrueFilter">"#,
    "<SqlExpression>1=1</SqlExpression><Parameters /></Filter><Name>$Default</Name></DefaultRuleDescription>",
    "</SubscriptionDescription></content></entry>",
);

const SUBSCRIPTION_UPDATE_XML: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>",
    "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
    "<DeadLetteringOnFilterEvaluationExceptions>false</DeadLetteringOnFilterEvaluationExceptions>",
    "<MaxDeliveryCount>17</MaxDeliveryCount></SubscriptionDescription></content></entry>",
);

const NAMED_RULE_XML: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    r#"<Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlFilter">"#,
    "<SqlExpression>score &lt; 7</SqlExpression><Parameters/></Filter>",
    r#"<Action xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlRuleAction">"#,
    "<SqlExpression>SET user.tag = 'ok'</SqlExpression><Parameters/></Action>",
    "<Name>AtomRule</Name></RuleDescription></content></entry>",
);

const DEFAULT_SQL_EAST_XML: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    r#"<Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlFilter">"#,
    "<SqlExpression>user.region = 'east'</SqlExpression><Parameters/></Filter>",
    "<Name>$Default</Name></RuleDescription></content></entry>",
);

fn topic_xml(mib: u64, message_kib: u64) -> String {
    format!(
        "<entry xmlns=\"http://www.w3.org/2005/Atom\"><content type=\"application/xml\">\
        <TopicDescription xmlns=\"http://schemas.microsoft.com/netservices/2010/10/servicebus/connect\">\
        <RequiresDuplicateDetection>false</RequiresDuplicateDetection>\
        <MaxSizeInMegabytes>{mib}</MaxSizeInMegabytes>\
        <MaxMessageSizeInKilobytes>{message_kib}</MaxMessageSizeInKilobytes>\
        </TopicDescription></content></entry>"
    )
}

fn subscription_sql_xml(expression: &str) -> String {
    SUBSCRIPTION_TRUE_XML
        .replace("TrueFilter", "SqlFilter")
        .replace("1=1", expression)
}

fn ns() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn entity_path(raw: &str) -> EntityPath {
    EntityPath::new(raw).unwrap()
}

fn amqp_map(entries: impl IntoIterator<Item = (&'static str, Value)>) -> OrderedMap<Value, Value> {
    entries
        .into_iter()
        .map(|(k, v)| (Value::String(k.to_owned()), v))
        .collect()
}

async fn stop_broker(broker: Broker) {
    tokio::task::spawn_blocking(move || drop(broker))
        .await
        .expect("broker stopped cleanly");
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

#[derive(Clone)]
struct CountingClock {
    now: Arc<AtomicU64>,
}

impl CountingClock {
    fn new(now: u64) -> Self {
        Self {
            now: Arc::new(AtomicU64::new(now)),
        }
    }

    fn primary(&self, observe: Arc<dyn Fn() + Send + Sync>) -> PrimaryClock {
        let clock = self.clone();
        PrimaryClock::new(
            move || {
                observe();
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
            let probes: [_; 6] =
                std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
            Self {
                raft: std::array::from_fn(|i| probes[i].local_addr().unwrap()),
                forward: std::array::from_fn(|i| probes[i + 3].local_addr().unwrap()),
            }
        }
    }
}

struct ReplicatedCluster {
    _directory: TempDir,
    ports: ClusterPorts,
    replicas: [PrimaryReplica; 3],
    owners: [Option<JoinHandle<()>>; 3],
    forwards: [Option<RunningForward>; 3],
    forward_routers: [PrimaryRouter; 3],
}

impl ReplicatedCluster {
    async fn start(initial_time: u64) -> Self {
        Self::observed(initial_time, ns(), Arc::new(|| {})).await
    }

    async fn observed(
        initial_time: u64,
        namespace: NamespaceName,
        observe: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        let directory = TempDir::new().unwrap();
        let ports = ClusterPorts::reserve();
        let placement = ConsensusIdentity::new(
            "routing-admin-capacity-fixture".into(),
            "fixed-group".into(),
            namespace,
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: ports.raft[i],
            }),
        )
        .unwrap();
        let forward_placement = ForwardPlacement::new(placement.clone(), ports.forward).unwrap();
        let clocks: [_; 3] = std::array::from_fn(|_| CountingClock::new(initial_time));
        let options = DriverOptions {
            tick_interval: Some(Duration::from_millis(30)),
            heartbeat_ticks: 1,
            election_ticks: 20,
            ..DriverOptions::default()
        };
        let mut limits = ApplicationLimits {
            max_originals: 4,
            ..ApplicationLimits::default()
        };
        limits.original_bytes = limits.original_charge().unwrap() * limits.max_originals;

        let mut replicas = Vec::with_capacity(3);
        let mut owners = Vec::with_capacity(3);
        let mut forwards = Vec::with_capacity(3);
        let mut forward_routers = Vec::with_capacity(3);

        for (slot, voter) in placement.voters().iter().enumerate() {
            let store = directory.path().join(format!("store-{}", voter.id));
            let (mut owner, replica) = PrimaryOwner::bind(
                placement.clone(),
                voter.id,
                options.clone(),
                limits,
                clocks[slot].primary(observe.clone()),
                true,
                || ConsensusFjallStore::open(store),
            )
            .await
            .unwrap();
            let (forward_owner, router) =
                ForwardOwner::bind(forward_placement.clone(), replica.clone())
                    .await
                    .unwrap();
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
            _directory: directory,
            ports,
            replicas: replicas.try_into().ok().unwrap(),
            owners: owners.try_into().ok().unwrap(),
            forwards: forwards.try_into().ok().unwrap(),
            forward_routers: forward_routers.try_into().ok().unwrap(),
        }
    }

    fn forward_router(&self, slot: usize) -> PrimaryRouter {
        self.forward_routers[slot].clone()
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

struct RunningAdmin {
    address: SocketAddr,
    cert_pem: String,
    retirement: AdminRetirement,
    task: JoinHandle<AdminListenerService>,
}

impl RunningAdmin {
    async fn start(handle: BrokerHandle) -> TestResult<Self> {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".into()])?;
        let cert_pem = cert.pem();
        let tls = protocol_amqp::tls_server_config(
            cert_pem.as_bytes(),
            key_pair.serialize_pem().as_bytes(),
        )?;
        let config = AdminTlsConfig::new(
            tls,
            JwtPolicy::from_json(&policy().to_string())?,
            ResourceScope::parse(ROOT)?,
        )?;
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let address = socket.local_addr()?;
        let mut service = AdminListenerService::new(socket, config, handle, ns(), WAIT);
        let retirement = service.retirement_handle();
        let task = tokio::spawn(async move {
            service.serve().await;
            service
        });
        Ok(Self {
            address,
            cert_pem,
            retirement,
            task,
        })
    }

    async fn channel(&self) -> TestResult<Channel> {
        Ok(Endpoint::from_shared(format!("https://{}", self.address))?
            .connect_timeout(Duration::from_secs(5))
            .timeout(WAIT)
            .tls_config(
                ClientTlsConfig::new()
                    .ca_certificate(Certificate::from_pem(&self.cert_pem))
                    .domain_name("localhost"),
            )?
            .connect()
            .await?)
    }

    async fn entity_client(&self) -> TestResult<EntityServiceClient<Channel>> {
        Ok(EntityServiceClient::new(self.channel().await?))
    }

    async fn rule_client(&self) -> TestResult<SubscriptionRuleServiceClient<Channel>> {
        Ok(SubscriptionRuleServiceClient::new(self.channel().await?))
    }

    async fn finish(self) -> TestResult {
        self.retirement.request();
        let mut service = timeout(WAIT, self.task).await??;
        timeout(WAIT, service.finish()).await?;
        assert!(service.take_failure().is_none());
        Ok(())
    }
}

fn full_atom_handler(handle: BrokerHandle) -> impl admin_api::atom::https::Handler {
    let namespace = ns();
    let definitions =
        SubscriptionDefinitions::new(namespace.clone(), handle.clone(), classify_admin_error);
    let queues = QueueDelete::new(namespace.clone(), definitions, handle.clone());
    let topics = TopicDelete::new(queues, handle.clone());
    let subscriptions = SubscriptionDelete::new(namespace.clone(), topics, handle.clone());
    let reads = RuleReads::new(namespace.clone(), subscriptions, handle.clone());
    RuleWrites::new(namespace, reads, handle)
}

struct RunningAtom {
    port: u16,
    client: TlsConnector,
    retirement: admin_api::atom::https::Retirement,
    task: JoinHandle<HttpsListener>,
}

impl RunningAtom {
    async fn start(handler: impl admin_api::atom::https::Handler) -> TestResult<Self> {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["127.0.0.1".into()])?;
        let config = Configuration::new(
            cert.pem().as_bytes(),
            key_pair.serialize_pem().as_bytes(),
            JwtPolicy::from_json(&policy().to_string())?,
            ns(),
            ResourceScope::parse(ROOT)?,
        )?;
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let port = socket.local_addr()?.port();
        let mut listener = HttpsListener::with_handler(socket, config, Arc::new(handler));
        let retirement = listener.retirement_handle();
        let task = tokio::spawn(async move {
            listener.serve().await;
            listener
        });
        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone())?;
        let client = TlsConnector::from(Arc::new(
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()?
                .with_root_certificates(roots)
                .with_no_client_auth(),
        ));
        Ok(Self {
            port,
            client,
            retirement,
            task,
        })
    }

    async fn exchange(
        &self,
        method: &str,
        target: &str,
        subject: &str,
        extra_headers: &str,
        body: &str,
    ) -> TestResult<String> {
        let token = sign(claims(subject));
        timeout(WAIT, async {
            let socket = TcpStream::connect(("127.0.0.1", self.port)).await?;
            let mut tls = self
                .client
                .connect(ServerName::try_from("127.0.0.1")?, socket)
                .await?;
            let request = format!(
                "{method} {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n{extra_headers}\r\n{body}",
                body.len()
            );
            tls.write_all(request.as_bytes()).await?;
            let mut reply = Vec::new();
            tls.take(256 * 1024).read_to_end(&mut reply).await?;
            Ok::<_, Box<dyn Error>>(String::from_utf8(reply)?)
        })
        .await?
    }

    async fn finish(self) -> TestResult {
        self.retirement.request();
        let mut listener = timeout(WAIT, self.task).await??;
        timeout(WAIT, listener.finish()).await?;
        assert!(listener.take_failure().is_none());
        Ok(())
    }
}

struct RunningAmqp {
    address: SocketAddr,
    retirement: protocol_amqp::AmqpListenerRetirement,
    task: JoinHandle<Option<AmqpListenerExit>>,
}

impl RunningAmqp {
    async fn start(handle: BrokerHandle) -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let mut service = AmqpListener::new(handle, ns()).into_tcp_service(listener);
        let retirement = service.retirement_handle();
        let task = tokio::spawn(async move {
            service.serve().await;
            service.finish().await;
            service.take_exit()
        });
        Ok(Self {
            address,
            retirement,
            task,
        })
    }

    async fn finish(self) -> TestResult {
        self.retirement.request();
        assert!(matches!(
            timeout(WAIT, self.task).await??,
            Some(AmqpListenerExit::Complete(Ok(())))
        ));
        Ok(())
    }
}

struct AmqpRuleClient {
    requests: Sender,
    responses: Receiver,
    next: u32,
    reply_to: String,
}

impl AmqpRuleClient {
    async fn attach(session: &mut Session, subscription_address: &str) -> TestResult<Self> {
        let node = format!("{subscription_address}/$management");
        let reply_to = format!("{subscription_address}-replies");
        let responses = Receiver::builder()
            .name(format!("{subscription_address}-responses"))
            .source(node.as_str())
            .target(reply_to.as_str())
            .attach(session)
            .await?;
        let requests = Sender::attach(
            session,
            format!("{subscription_address}-requests"),
            node.as_str(),
        )
        .await?;
        Ok(Self {
            requests,
            responses,
            next: 0,
            reply_to,
        })
    }

    async fn call(
        &mut self,
        operation: &str,
        body: OrderedMap<Value, Value>,
    ) -> TestResult<Message> {
        self.next += 1;
        let msg = Message::builder()
            .properties(Properties {
                message_id: Some(format!("req-{}", self.next).into()),
                reply_to: Some(self.reply_to.clone()),
                ..Properties::default()
            })
            .application_properties(
                ApplicationProperties::builder()
                    .insert(protocol_amqp::OPERATION_PROPERTY, operation)
                    .build(),
            )
            .body(Body::Value(Value::Map(body)))
            .build();
        assert!(matches!(
            self.requests.send(msg).await?,
            Outcome::Accepted(_)
        ));
        let delivery = timeout(WAIT, self.responses.recv()).await??;
        let reply = delivery.message().clone();
        self.responses.accept(&delivery).await?;
        Ok(reply)
    }

    async fn add_sql(
        &mut self,
        name: &str,
        filter: &str,
        action: Option<&str>,
    ) -> TestResult<Message> {
        self.call(
            protocol_amqp::ADD_RULE_OPERATION,
            amqp_map([
                ("rule-name", Value::String(name.into())),
                (
                    "rule-description",
                    Value::Map(amqp_map([
                        (
                            "sql-filter",
                            Value::Map(amqp_map([("expression", Value::String(filter.into()))])),
                        ),
                        (
                            "sql-rule-action",
                            action
                                .map(|expr| {
                                    Value::Map(amqp_map([(
                                        "expression",
                                        Value::String(expr.into()),
                                    )]))
                                })
                                .unwrap_or(Value::Null),
                        ),
                    ])),
                ),
            ]),
        )
        .await
    }

    async fn add_correlation(&mut self, name: &str, subject: &str) -> TestResult<Message> {
        self.call(
            protocol_amqp::ADD_RULE_OPERATION,
            amqp_map([
                ("rule-name", Value::String(name.into())),
                (
                    "rule-description",
                    Value::Map(amqp_map([
                        (
                            "correlation-filter",
                            Value::Map(amqp_map([("label", Value::String(subject.into()))])),
                        ),
                        ("sql-rule-action", Value::Null),
                        ("rule-name", Value::String(name.into())),
                    ])),
                ),
            ]),
        )
        .await
    }

    async fn remove(&mut self, name: &str) -> TestResult<Message> {
        self.call(
            protocol_amqp::REMOVE_RULE_OPERATION,
            amqp_map([("rule-name", Value::String(name.into()))]),
        )
        .await
    }

    async fn enumerate(&mut self, skip: i32, top: i32) -> TestResult<Message> {
        self.call(
            protocol_amqp::ENUMERATE_RULES_OPERATION,
            amqp_map([("skip", Value::Int(skip)), ("top", Value::Int(top))]),
        )
        .await
    }
}

fn amqp_status(message: &Message) -> i32 {
    match message
        .application_properties
        .as_ref()
        .and_then(|props| props.get(protocol_amqp::STATUS_CODE_PROPERTY))
    {
        Some(Value::Int(code)) => *code,
        other => panic!("unexpected AMQP status property: {other:?}"),
    }
}

fn amqp_error_condition(message: &Message) -> Option<&Symbol> {
    match message
        .application_properties
        .as_ref()
        .and_then(|props| props.get(protocol_amqp::ERROR_CONDITION_PROPERTY))
    {
        Some(Value::Symbol(symbol)) => Some(symbol),
        _ => None,
    }
}

async fn publish_region_pair(
    address: SocketAddr,
    topic: &str,
    subscription: &str,
    expected_region: &str,
) -> TestResult {
    let mut connection = Connection::builder()
        .container_id("routing-region-check")
        .open(format!("amqp://{address}").as_str())
        .await?;
    let mut session = Session::begin(&mut connection).await?;
    let mut sender = Sender::attach(&mut session, "publisher", topic).await?;
    let other = if expected_region == "east" {
        "west"
    } else {
        "east"
    };
    for region in [other, expected_region] {
        let message = Message::builder()
            .properties(Properties {
                message_id: Some(region.into()),
                ..Properties::default()
            })
            .application_properties(
                ApplicationProperties::builder()
                    .insert("region", Value::String(region.into()))
                    .build(),
            )
            .body(Body::Data(vec![region.as_bytes().to_vec().into()]))
            .build();
        assert!(matches!(sender.send(message).await?, Outcome::Accepted(_)));
    }
    let mut receiver = Receiver::attach(&mut session, "filtered", subscription).await?;
    let delivery = timeout(WAIT, receiver.recv()).await??;
    assert_eq!(
        delivery.message().body,
        Body::Data(vec![expected_region.as_bytes().to_vec().into()])
    );
    receiver.accept(&delivery).await?;
    assert!(
        timeout(Duration::from_millis(250), receiver.recv())
            .await
            .is_err(),
        "non-matching region unexpectedly reached subscription"
    );
    connection.close().await?;
    Ok(())
}

/// Holds cleanup deletions for specified key prefixes while letting hides and
/// ordinary commands commit cleanly without clock races.
#[derive(Clone)]
struct HoldDeletesStore<S> {
    inner: S,
    held_prefixes: Arc<Mutex<Vec<Key>>>,
}

impl<S> HoldDeletesStore<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            held_prefixes: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn hold_prefix(&self, prefix: Key) {
        self.held_prefixes.lock().unwrap().push(prefix);
    }
}

impl<S: StateStore> StateStore for HoldDeletesStore<S> {
    fn get(&self, key: &[u8]) -> Result<Option<StoreVal>, StorageError> {
        self.inner.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        let held = self.held_prefixes.lock().unwrap();
        if batch.mutations().iter().any(|mutation| {
            matches!(mutation, Mutation::Delete { key } if held.iter().any(|prefix| key.starts_with(prefix)))
        }) {
            return Err(StorageError::Backend {
                operation: "hold retirement cleanup",
                detail: "fixture holds cleanup page for mid-retirement reopen".into(),
            });
        }
        self.inner.apply(batch)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.inner.snapshot()
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, StoreVal)>, StorageError> {
        self.inner.scan_from(prefix, start, limit)
    }
}

/// Normal clock until `arm_hide_only()`, which permits exactly one hide stamp
/// and then returns 0 so subsequent background cleanup pages hold behind the
/// clock regression floor until reopen.
#[derive(Clone)]
struct SteppedHideClock {
    now_millis: Arc<AtomicU64>,
    hide_phase: Arc<AtomicU8>,
}

impl SteppedHideClock {
    fn at(now_millis: u64) -> Self {
        Self {
            now_millis: Arc::new(AtomicU64::new(now_millis)),
            hide_phase: Arc::new(AtomicU8::new(0)),
        }
    }

    fn set(&self, now_millis: u64) {
        self.now_millis.store(now_millis, Ordering::SeqCst);
    }

    fn arm_hide_only(&self) {
        self.hide_phase.store(1, Ordering::SeqCst);
    }
}

impl Clock for SteppedHideClock {
    fn now(&self) -> Timestamp {
        let prev = match self
            .hide_phase
            .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(prev) | Err(prev) => prev,
        };
        if prev == 2 {
            Timestamp::from_millis(0)
        } else {
            Timestamp::from_millis(self.now_millis.load(Ordering::SeqCst))
        }
    }
}

fn finite_message(id: &str, bytes: usize) -> Message {
    Message::builder()
        .properties(Properties {
            message_id: Some(id.to_owned().into()),
            ..Properties::default()
        })
        .body(Body::Data(vec![vec![42; bytes].into()]))
        .build()
}

fn send_content(message: &Message) -> TestResult<CommandKind> {
    Ok(CommandKind::SendContent {
        content: MessageContent::Amqp(amqp::encode_message(message)?),
    })
}

fn measure_finite_topic_usage(
    children: &[(&str, SubscriptionConfig)],
    copies: &[&Message],
) -> TestResult<u64> {
    let namespace = ns();
    let topic = entity_path("events");
    let mut ledger = TopicLedger::memory(namespace.clone(), topic.clone())?;
    let mut apply = |kind| {
        ledger.apply(&Command::new(
            namespace.clone(),
            topic.clone(),
            Timestamp::from_millis(1_000),
            kind,
        ))
    };
    apply(CommandKind::CreateTopic {
        config: TopicConfig::default(),
    })?;
    for (name, config) in children {
        apply(CommandKind::CreateSubscription {
            name: SubscriptionName::new(*name)?,
            config: *config,
        })?;
    }
    for copy in copies {
        apply(send_content(copy)?)?;
    }
    Ok(ledger.usage()?.bytes())
}

fn peek_ids(handle: &BrokerHandle, path: &EntityPath) -> TestResult<Vec<String>> {
    let CommandOutcome::Peeked(rows) = handle.submit_blocking(
        ns(),
        path.clone(),
        CommandKind::Peek {
            from_sequence: SequenceNumber::new(1),
            max_messages: 10,
            session: None,
        },
    )?
    else {
        panic!("expected a peek page");
    };
    Ok(rows.into_iter().map(|row| row.message_id).collect())
}

#[tokio::test(flavor = "current_thread")]
async fn namespace_rate_drop_drains_pending_request_on_only_runtime_thread() -> TestResult {
    use cluster::consensus::driver::primary::NamespaceLeases;
    use domain::admission::NamespaceRate;
    use std::{future::Future, task::Context};

    let cluster = ReplicatedCluster::start(1000).await;
    cluster.wait_for_leader(0).await;
    let router = PrimaryRouter::new(
        cluster.forward_router(1).placement().clone(),
        cluster.replicas.clone(),
        2,
    )?;
    let escrow = NamespaceLeases::provision_rated(
        std::slice::from_ref(&router),
        1,
        NamespaceRate {
            originals: 1,
            window_millis: 1000,
        },
        Instant::now() + WAIT,
    )
    .await?;
    let broker =
        server::FairBroker::spawn(vec![(&escrow, 1)], 1, tokio::runtime::Handle::current())?;
    let handle = broker.handle(&router).unwrap();
    let create = || CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let mut call = Box::pin(handle.submit(ns(), entity_path("pending"), create()));
    assert!(
        call.as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    // The primary cannot complete before this thread yields. Joining
    // synchronously here would prevent both apply and its deadline.
    drop(broker);
    assert_eq!(
        handle.submit(ns(), entity_path("late"), create()).await,
        Err(SubmitError::BrokerStopped)
    );
    assert_eq!(timeout(WAIT, call).await??, CommandOutcome::QueueCreated);
    cluster.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_rate_weighted_broker_bounds_waiters_and_serves_quiet_tenant() -> TestResult {
    use cluster::consensus::driver::primary::NamespaceLeases;
    use domain::admission::{Lease, NamespaceRate};
    use server::FairBroker;
    use std::{future::Future, task::Context};

    let (events, order) = flume::unbounded();
    let (resume, gate) = flume::bounded(1);
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut clusters = Vec::new();
    let mut routes = Vec::new();
    let mut leases = Vec::new();
    let queue = entity_path("inbox");
    let deadline = || Instant::now() + WAIT;
    for label in ["noisy", "quiet"] {
        let namespace = NamespaceName::new(label)?;
        let events = events.clone();
        let gate = gate.clone();
        let armed = armed.clone();
        let cluster = ReplicatedCluster::observed(
            1000,
            namespace.clone(),
            Arc::new(move || {
                events.send(label).unwrap();
                if armed.swap(false, Ordering::SeqCst) {
                    gate.recv_timeout(WAIT).unwrap();
                }
            }),
        )
        .await;
        cluster.wait_for_leader(0).await;
        let router = PrimaryRouter::new(
            cluster.forward_router(1).placement().clone(),
            cluster.replicas.clone(),
            2,
        )?;
        let escrow = NamespaceLeases::provision_rated(
            std::slice::from_ref(&router),
            8,
            NamespaceRate {
                originals: 4,
                window_millis: 1000,
            },
            deadline(),
        )
        .await?;
        escrow
            .acquire(
                &router,
                Lease {
                    epoch: 1,
                    slots: 8,
                    expires: Timestamp::from_millis(5000),
                },
                deadline(),
            )
            .await?;
        router
            .propose(
                &namespace,
                queue.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                deadline(),
            )
            .await?;
        clusters.push(cluster);
        routes.push(router);
        leases.push(escrow);
    }
    let mut live = std::collections::BTreeSet::new();
    for cluster in &clusters {
        for address in cluster.ports.raft.into_iter().chain(cluster.ports.forward) {
            assert!(live.insert(address), "overlapping live endpoint {address}");
            #[cfg(target_os = "linux")]
            assert_eq!(
                std::net::UdpSocket::bind(address).unwrap_err().kind(),
                std::io::ErrorKind::AddrInUse,
                "missing endpoint lease at {address}"
            );
        }
    }
    let spawn = || {
        FairBroker::spawn(
            vec![(&leases[0], 2), (&leases[1], 1)],
            4,
            tokio::runtime::Handle::current(),
        )
    };
    let broker = spawn()?;
    let noisy = broker.handle(&routes[0]).unwrap();
    let quiet = broker.handle(&routes[1]).unwrap();
    let send = |id: usize| CommandKind::SendContent {
        content: MessageContent::Raw(domain::RawMessage {
            message_id: format!("work-{id}"),
            body: vec![17],
            ..Default::default()
        }),
    };
    // Pause the first real primary stamp. Poll each caller once to put its
    // request in the broker inbox before allowing the owner to choose again.
    drop(order.drain());
    armed.store(true, Ordering::SeqCst);
    let mut pending = Vec::new();
    for i in 0..7 {
        let (handle, route) = if i < 5 {
            (&noisy, &routes[0])
        } else {
            (&quiet, &routes[1])
        };
        let mut call = Box::pin(handle.submit(route.namespace().clone(), queue.clone(), send(i)));
        assert!(
            call.as_mut()
                .poll(&mut Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        pending.push(call);
        if i == 0 {
            assert_eq!(timeout(WAIT, order.recv_async()).await??, "noisy");
        }
    }
    assert_eq!(
        noisy
            .submit(routes[0].namespace().clone(), queue.clone(), send(7))
            .await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::NamespaceBacklogFull { limit: 4 }
        )))
    );
    assert_eq!(
        noisy.submit_blocking(routes[0].namespace().clone(), queue.clone(), send(8)),
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::NamespaceBacklogFull { limit: 4 }
        )))
    );
    resume.send(())?;
    let limited = Err(SubmitError::Propose(ProposeError::Broker(
        BrokerError::NamespaceRateExceeded {
            limit: 4,
            window_millis: 1000,
        },
    )));
    for (i, call) in pending.into_iter().enumerate() {
        let result = call.await;
        if i == 4 {
            assert_eq!(result, limited);
        } else {
            let sequence = if i < 4 { i + 1 } else { i - 4 };
            assert_eq!(
                result?,
                CommandOutcome::Sent {
                    sequence: SequenceNumber::new(sequence as u64)
                }
            );
        }
    }
    assert_eq!(
        order.drain().collect::<Vec<_>>(),
        ["noisy", "quiet", "noisy", "noisy", "quiet", "noisy"]
    );
    broker.shutdown().await.unwrap();
    let restarted = spawn()?;
    assert_eq!(
        restarted
            .handle(&routes[0])
            .unwrap()
            .submit(routes[0].namespace().clone(), queue, send(4))
            .await,
        limited
    );
    restarted.shutdown().await.unwrap();
    for cluster in clusters {
        cluster.finish().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_leases_gate_bound_and_unbound_replicated_broker_writes() -> TestResult {
    use cluster::consensus::driver::primary::NamespaceLeases;
    use domain::{IndexedApplyOutcome, admission::Lease};

    let cluster = ReplicatedCluster::start(1_000).await;
    cluster.wait_for_leader(0).await;
    let follower = cluster.forward_router(1);
    let owner = PrimaryRouter::new(follower.placement().clone(), cluster.replicas.clone(), 3)?;
    let deadline = || Instant::now() + Duration::from_secs(10);
    let escrow = NamespaceLeases::provision(std::slice::from_ref(&owner), 2, deadline()).await?;
    let broker = Broker::spawn_replicated(follower, tokio::runtime::Handle::current());
    let handle = broker.handle();
    let topic = entity_path("publications");
    handle
        .submit(
            ns(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await?;
    let mut paths = Vec::new();
    for name in ["one", "two"] {
        let name = SubscriptionName::new(name)?;
        paths.push(topic.subscription(&name)?);
        handle
            .submit(
                ns(),
                topic.clone(),
                CommandKind::CreateSubscription {
                    name,
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;
    }
    let binding = handle.bind_entity(ns(), topic.clone()).await?;
    let send = |id: &str| CommandKind::SendContent {
        content: MessageContent::Raw(domain::RawMessage {
            message_id: id.into(),
            body: vec![17],
            ..Default::default()
        }),
    };
    assert!(matches!(
        handle.submit_bound(binding.clone(), send("missing")).await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::RetainedCapacityExceeded { limit: 0, .. }
        )))
    ));
    let acquired = escrow
        .acquire(
            &owner,
            Lease {
                epoch: 1,
                slots: 2,
                expires: Timestamp::from_millis(2000),
            },
            deadline(),
        )
        .await?;
    assert!(matches!(
        acquired.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::NamespaceLeaseCommitted { live: 0 })
    ));
    handle.submit_bound(binding, send("accepted")).await?;
    assert!(matches!(
        handle.submit(ns(), topic, send("full")).await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::RetainedCapacityExceeded {
                committed: 4,
                limit: 2
            }
        )))
    ));
    for path in paths {
        assert_eq!(peek_ids(&handle, &path)?, ["accepted"]);
    }
    drop(handle);
    stop_broker(broker).await;
    cluster.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replicated_entity_admin_amqp_rules_and_box2_atom_refusals() -> TestResult {
    let mut cluster = ReplicatedCluster::start(1_000).await;
    cluster.wait_for_leader(0).await;

    // Route through follower slot 1 over loopback forwarding to verify quorum
    // routing end to end.
    let broker =
        Broker::spawn_replicated(cluster.forward_router(1), tokio::runtime::Handle::current());
    let handle = broker.handle();
    let admin = RunningAdmin::start(handle.clone()).await?;
    let atom = RunningAtom::start(full_atom_handler(handle.clone())).await?;
    let finite_atom = RunningAtom::start(FiniteTopicDefinitions::new(
        ns(),
        handle.clone(),
        classify_admin_error,
    ))
    .await?;
    let amqp = RunningAmqp::start(handle.clone()).await?;

    let token = sign(claims("operator"));
    let mut entities = admin.entity_client().await?;
    let mut rules_rpc = admin.rule_client().await?;

    // Box 1 (Replicated): native Create/Get/List + session subscription +
    // duplicate/collision/missing-parent/foreign-namespace refusal without
    // allocating extra generations.
    let created_queue = entities
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "orders".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(created_queue.path, "orders");
    assert_eq!(created_queue.max_size_bytes, None);
    assert_eq!(created_queue.used_logical_bytes, None);
    assert_eq!(created_queue.placement_group_id, None);

    entities
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                kind: wire::EntityKind::Topic as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?;
    entities
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                kind: wire::EntityKind::Subscription as i32,
                subscription_topic: Some("events".into()),
                subscription_name: Some("workers".into()),
                ..Default::default()
            },
            &token,
        ))
        .await?;

    // Session-enabled subscription routes through replicated V14 and reads back
    // via native GetEntity.
    assert!(matches!(
        handle
            .submit(
                ns(),
                entity_path("events"),
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new("session-sub")?,
                    config: SubscriptionConfig {
                        requires_session: true,
                        ..SubscriptionConfig::default()
                    },
                },
            )
            .await?,
        CommandOutcome::SubscriptionCreated { .. }
    ));
    let session_entity = entities
        .get_entity(request(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                subscription_topic: Some("events".into()),
                subscription_name: Some("session-sub".into()),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(session_entity.requires_session, Some(true));
    assert_eq!(session_entity.max_size_bytes, None);
    assert_eq!(session_entity.used_logical_bytes, None);

    let listed = entities
        .list_entities(request(
            wire::ListEntitiesRequest {
                namespace: "tenant".into(),
                selection: wire::EntitySelection::All as i32,
                page_size: 20,
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(listed.entities.len(), 4);
    for entity in &listed.entities {
        assert_eq!(entity.max_size_bytes, None);
        assert_eq!(entity.used_logical_bytes, None);
        assert_eq!(entity.placement_group_id, None);
    }

    // Duplicate, cross-kind collision, missing parent, foreign namespace refuse
    // without consuming extra generations.
    for (req, expected_code) in [
        (
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "orders".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            Code::AlreadyExists,
        ),
        (
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                kind: wire::EntityKind::Topic as i32,
                ..Default::default()
            },
            Code::AlreadyExists,
        ),
        (
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "orders".into(),
                kind: wire::EntityKind::Topic as i32,
                ..Default::default()
            },
            Code::AlreadyExists,
        ),
        (
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            Code::AlreadyExists,
        ),
        (
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                kind: wire::EntityKind::Subscription as i32,
                subscription_topic: Some("events".into()),
                subscription_name: Some("workers".into()),
                ..Default::default()
            },
            Code::AlreadyExists,
        ),
        (
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                kind: wire::EntityKind::Subscription as i32,
                subscription_topic: Some("missing-topic".into()),
                subscription_name: Some("workers".into()),
                ..Default::default()
            },
            Code::NotFound,
        ),
        (
            wire::CreateEntityRequest {
                namespace: "other".into(),
                path: "foreign".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            Code::PermissionDenied,
        ),
    ] {
        assert_eq!(
            entities
                .create_entity(request(req, &token))
                .await
                .unwrap_err()
                .code(),
            expected_code
        );
    }
    let workers_path = entity_path("events").subscription(&SubscriptionName::new("workers")?)?;
    for path in [entity_path("orders"), entity_path("events"), workers_path] {
        assert_eq!(handle.bind_entity(ns(), path).await?.generation(), 1);
    }

    // Record leader applied ordinal before testing EVERY replicated
    // pre-submission refusal: none may submit a Raft proposal.
    let ordinal_before_refusals = cluster.replicas[0].status().applied_ordinal;

    // Native UpdateEntity, GetEntityGeneration, DeleteEntity refuse
    // pre-submission.
    assert_eq!(
        entities
            .update_entity(request(
                wire::UpdateEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    kind: wire::EntityKind::Queue as i32,
                    max_delivery_count: Some(5),
                    ..Default::default()
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        entities
            .get_entity_generation(request(
                wire::GetEntityGenerationRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    kind: wire::EntityKind::Queue as i32,
                    ..Default::default()
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        entities
            .delete_entity(request(
                wire::DeleteEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    kind: wire::EntityKind::Queue as i32,
                    expected_generation: Some(1),
                    listener_epoch: vec![1; admin_api::LIFECYCLE_EPOCH_BYTES],
                    ..Default::default()
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );

    // Native SubscriptionRuleService (Create/Get/List/Delete) refuses
    // pre-submission on replicated owner.
    let rule_scope = Some(wire::RuleScope {
        namespace: "tenant".into(),
        topic: "events".into(),
        subscription: "workers".into(),
        expected_generation: Some(1),
    });
    assert_eq!(
        rules_rpc
            .create_rule(request(
                wire::CreateRuleRequest {
                    scope: rule_scope.clone(),
                    name: "NativeRule".into(),
                    filter: Some(wire::RuleCreateFilter {
                        filter: Some(CreateFilter::MatchAll(true)),
                    }),
                    sql_action: None,
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        rules_rpc
            .get_rule(request(
                wire::GetRuleRequest {
                    scope: rule_scope.clone(),
                    name: "$Default".into(),
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        rules_rpc
            .list_rules(request(
                wire::ListRulesRequest {
                    scope: rule_scope.clone(),
                    page_size: 10,
                    continuation: None,
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        rules_rpc
            .delete_rule(request(
                wire::DeleteRuleRequest {
                    scope: rule_scope,
                    name: "$Default".into(),
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );

    // Box 4 (Replicated): capacity/placement CreateEntity and finite-queue
    // broker commands refuse pre-submission without selecting finite_topic or
    // capacity_test_adapter fallbacks.
    for req in [
        wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "cap-q".into(),
            kind: wire::EntityKind::Queue as i32,
            max_size_bytes: Some(QUEUE_CAPACITY_GRANULARITY_BYTES),
            ..Default::default()
        },
        wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "usage-q".into(),
            kind: wire::EntityKind::Queue as i32,
            used_logical_bytes: Some(0),
            ..Default::default()
        },
        wire::CreateEntityRequest {
            namespace: "tenant".into(),
            path: "placed-q".into(),
            kind: wire::EntityKind::Queue as i32,
            placement_group_id: Some("pg-1".into()),
            ..Default::default()
        },
    ] {
        assert_eq!(
            entities
                .create_entity(request(req, &token))
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
    }
    assert_eq!(
        handle
            .submit(
                ns(),
                entity_path("finite-q"),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        capacity: QueueCapacity::Finite {
                            max_size_bytes: QUEUE_CAPACITY_GRANULARITY_BYTES,
                        },
                        ..QueueConfig::default()
                    },
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::CapacityStateUnsupported
        )))
    );
    assert_eq!(
        handle
            .submit(
                ns(),
                entity_path("orders"),
                CommandKind::UpdateQueue {
                    update: QueueConfigUpdate {
                        capacity: Some(QueueCapacity::Finite {
                            max_size_bytes: QUEUE_CAPACITY_GRANULARITY_BYTES,
                        }),
                        ..QueueConfigUpdate::default()
                    },
                },
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::CapacityStateUnsupported
        )))
    );

    // Atom GET singletons succeed via quorum read; Atom writes (including
    // Box 2 Profile 2A initial SQL `$Default`), Atom rules, Atom deletes, and
    // FiniteTopicDefinitions all refuse pre-submission with HTTP 501.
    for target in [
        "/orders?api-version=2024-05&enrich=False",
        "/events?api-version=2024-05&enrich=False",
        "/events/Subscriptions/workers?api-version=2024-05&enrich=False",
    ] {
        let reply = atom.exchange("GET", target, "operator", "", "").await?;
        assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
    }

    let sql_init_body = subscription_sql_xml("user.region = 'west'");
    for (method, target, headers, body) in [
        ("PUT", "/atom-q?api-version=2024-05", ATOM_XML, QUEUE_XML),
        (
            "PUT",
            "/atom-t?api-version=2024-05",
            ATOM_XML,
            topic_xml(1024, 128).as_str(),
        ),
        (
            "PUT",
            "/events/Subscriptions/atom-sub?api-version=2024-05",
            ATOM_XML,
            SUBSCRIPTION_TRUE_XML,
        ),
        // Box 2 Profile 2A: initial SQL `$Default` on subscription create.
        (
            "PUT",
            "/events/Subscriptions/sql-init?api-version=2024-05",
            ATOM_XML,
            sql_init_body.as_str(),
        ),
        (
            "GET",
            "/events/Subscriptions/workers/Rules?api-version=2024-05&enrich=False&$skip=0&$top=100",
            "",
            "",
        ),
        (
            "GET",
            "/events/Subscriptions/workers/Rules/$Default?api-version=2024-05&enrich=False",
            "",
            "",
        ),
        (
            "PUT",
            "/events/Subscriptions/workers/Rules/AtomRule?api-version=2024-05",
            ATOM_XML,
            NAMED_RULE_XML,
        ),
        (
            "DELETE",
            "/events/Subscriptions/workers/Rules/$Default?api-version=2024-05",
            "",
            "",
        ),
        // Box 3: opt-in Atom delete wrappers refuse pre-submission.
        ("DELETE", "/orders?api-version=2024-05", "", ""),
        ("DELETE", "/events?api-version=2024-05", "", ""),
        (
            "DELETE",
            "/events/Subscriptions/workers?api-version=2024-05",
            "",
            "",
        ),
    ] {
        let reply = atom
            .exchange(method, target, "operator", headers, body)
            .await?;
        assert!(
            reply.starts_with("HTTP/1.1 501 "),
            "{method} {target} expected 501, got: {reply}"
        );
    }

    // Box 4: FiniteTopicDefinitions refuses ordinary/replicated PUT and GET.
    let finite_put = finite_atom
        .exchange(
            "PUT",
            "/events?api-version=2024-05",
            "operator",
            ATOM_XML,
            &topic_xml(2048, 128),
        )
        .await?;
    assert!(finite_put.starts_with("HTTP/1.1 501 "), "{finite_put}");
    let finite_get = finite_atom
        .exchange(
            "GET",
            "/events?api-version=2024-05&enrich=False",
            "operator",
            "",
            "",
        )
        .await?;
    assert!(finite_get.starts_with("HTTP/1.1 501 "), "{finite_get}");

    // Confirm ZERO Raft proposals were submitted by ANY refusal above, and
    // Box 2 Profile 2A did not downgrade or create `sql-init`.
    assert_eq!(
        cluster.replicas[0].status().applied_ordinal,
        ordinal_before_refusals,
        "pre-submission refusals must not append Raft entries"
    );
    assert_eq!(
        entities
            .get_entity(request(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    subscription_topic: Some("events".into()),
                    subscription_name: Some("sql-init".into()),
                    ..Default::default()
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );

    // Box 1 (Replicated AMQP rules) + Box 2 Profile 2B pre-submission refusal:
    let mut connection = Connection::builder()
        .container_id("replicated-amqp-rules")
        .open(format!("amqp://{}", amqp.address).as_str())
        .await?;
    let mut session = Session::begin(&mut connection).await?;
    let mut mgmt = AmqpRuleClient::attach(&mut session, "events/subscriptions/workers").await?;

    // Invalid SQL filter and invalid SQL action refuse before Raft submission.
    let ordinal_before_bad_sql = cluster.replicas[0].status().applied_ordinal;
    assert_eq!(
        amqp_status(&mgmt.add_sql("BadFilter", "user.region =", None).await?),
        400
    );
    assert_eq!(
        amqp_status(&mgmt.add_sql("BadAction", "1 = 1", Some("SET =")).await?),
        400
    );
    assert_eq!(
        cluster.replicas[0].status().applied_ordinal,
        ordinal_before_bad_sql,
        "invalid SQL filter/action must refuse without Raft submission"
    );

    // Replace `$Default` with an actionless unparameterized SQL rule via AMQP,
    // plus add correlation and SQL+action rules, and verify quorum convergence.
    assert_eq!(amqp_status(&mgmt.remove("$Default").await?), 200);
    assert_eq!(
        amqp_status(
            &mgmt
                .add_sql("$Default", "user.region = 'west'", None)
                .await?
        ),
        200
    );
    assert_eq!(
        amqp_status(&mgmt.add_correlation("Priority", "urgent").await?),
        200
    );
    assert_eq!(
        amqp_status(
            &mgmt
                .add_sql("Rewrite", "score < 7", Some("SET user.tag = 'ok'"))
                .await?
        ),
        200
    );
    cluster.sync_followers_to(0).await;

    // Bounded pagination across replicated rules (`skip`/`top` + `204` past end).
    let page1 = mgmt.enumerate(0, 2).await?;
    assert_eq!(amqp_status(&page1), 200);
    let Body::Value(Value::Map(page1_map)) = &page1.body else {
        panic!("expected rule page map");
    };
    let Some(Value::List(page1_rules)) = page1_map.get(&Value::String("rules".into())) else {
        panic!("missing rules list");
    };
    assert_eq!(page1_rules.len(), 2);

    let page2 = mgmt.enumerate(2, 2).await?;
    assert_eq!(amqp_status(&page2), 200);
    let Body::Value(Value::Map(page2_map)) = &page2.body else {
        panic!("expected second rule page map");
    };
    let Some(Value::List(page2_rules)) = page2_map.get(&Value::String("rules".into())) else {
        panic!("missing second rules list");
    };
    assert_eq!(page2_rules.len(), 1);

    let past_end = mgmt.enumerate(3, 2).await?;
    assert_eq!(amqp_status(&past_end), 204);

    // Box 2 Profile 2B (Replicated): Atom `If-Match: *` replacing existing
    // actionless unparameterized SQL `$Default` refuses pre-submission (`501`)
    // with zero Raft proposals and original `'west'` rule untouched.
    let ordinal_before_box2b = cluster.replicas[0].status().applied_ordinal;
    let reply = atom
        .exchange(
            "PUT",
            "/events/Subscriptions/workers/Rules/$Default?api-version=2024-05",
            "operator",
            REPLACE_XML,
            DEFAULT_SQL_EAST_XML,
        )
        .await?;
    assert!(reply.starts_with("HTTP/1.1 501 "), "{reply}");
    assert_eq!(
        cluster.replicas[0].status().applied_ordinal,
        ordinal_before_box2b,
        "replicated Profile 2B refusal must not append Raft entries"
    );
    let intact = mgmt.enumerate(0, 10).await?;
    assert_eq!(amqp_status(&intact), 200);
    assert!(
        format!("{:?}", intact.body).contains("user.region = 'west'"),
        "original SQL $Default rule must remain untouched: {:?}",
        intact.body
    );

    assert_eq!(amqp_status(&mgmt.remove("Priority").await?), 200);

    // Minority loss on replicated AMQP rule enumeration returns 503
    // `amqp:resource-locked` (`QuorumUnavailable`), distinct from 500.
    cluster.retire_node(0).await;
    cluster.retire_node(2).await;
    let unavailable = mgmt.enumerate(0, 10).await?;
    assert_eq!(amqp_status(&unavailable), 503);
    assert_eq!(
        amqp_error_condition(&unavailable).map(Symbol::as_str),
        Some("amqp:resource-locked")
    );

    connection.close().await?;
    amqp.finish().await?;
    finite_atom.finish().await?;
    atom.finish().await?;
    admin.finish().await?;
    stop_broker(broker).await;
    cluster.finish().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_enabled_updates_native_rules_and_both_box2_atom_sql_profiles() -> TestResult {
    let provider = DurableProvider::temporary()?.preserving_failures();
    let store = provider.open()?;
    let clock = ManualClock::at(1_000);
    let broker = Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store.clone()), clock.clone()),
        ns(),
    );
    let handle = broker.handle();
    let admin = RunningAdmin::start(handle.clone()).await?;
    let atom = RunningAtom::start(full_atom_handler(handle.clone())).await?;
    let amqp = RunningAmqp::start(handle.clone()).await?;

    let token = sign(claims("operator"));
    let mut entities = admin.entity_client().await?;
    let mut rules_rpc = admin.rule_client().await?;

    // Box 1 (Local enabled): native Create + UpdateEntity (real change, valid
    // no-change preserving generation, and expired pre-admission control).
    entities
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "orders".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?;
    entities
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                kind: wire::EntityKind::Topic as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?;
    entities
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                kind: wire::EntityKind::Subscription as i32,
                subscription_topic: Some("events".into()),
                subscription_name: Some("workers".into()),
                ..Default::default()
            },
            &token,
        ))
        .await?;

    let update_req = wire::UpdateEntityRequest {
        namespace: "tenant".into(),
        path: "orders".into(),
        kind: wire::EntityKind::Queue as i32,
        max_delivery_count: Some(7),
        lock_duration_millis: Some(4_000),
        ..Default::default()
    };
    assert_eq!(
        entities
            .update_entity(request(update_req.clone(), &token))
            .await?
            .into_inner()
            .state,
        "updated"
    );
    // Valid no-change update succeeds and keeps generation == 1.
    assert_eq!(
        entities
            .update_entity(request(update_req, &token))
            .await?
            .into_inner()
            .state,
        "updated"
    );
    assert_eq!(
        entities
            .get_entity_generation(request(
                wire::GetEntityGenerationRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    kind: wire::EntityKind::Queue as i32,
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner()
            .generation,
        1
    );

    // Pre-admission expired control on native update fails Unavailable without
    // mutating state.
    let before_expired = store.snapshot()?;
    let lifecycle_admin = AdminService::new(ns(), handle.clone())
        .with_lifecycle_epoch([9; admin_api::LIFECYCLE_EPOCH_BYTES]);
    let expired = RequestControl::with_deadline(Instant::now() - Duration::from_secs(1));
    assert_eq!(
        with_request_control(
            expired,
            lifecycle_admin.update(
                EntityLifecycleRequest {
                    namespace: "tenant".into(),
                    address: EntityAddress::Entity {
                        path: "orders".into(),
                    },
                    kind: EntityKind::Queue,
                },
                EntityUpdateOptions {
                    max_delivery_count: Some(9),
                    ..Default::default()
                },
            ),
        )
        .await,
        Err(ServiceError::Backend(SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unavailable)
        )))
    );
    assert_eq!(store.snapshot()?, before_expired);

    // Native SubscriptionRuleService: Create/Get/paginated List with opaque
    // cursor/Delete under exact generation + stale generation refusal.
    let exact_scope = |generation: u64| {
        Some(wire::RuleScope {
            namespace: "tenant".into(),
            topic: "events".into(),
            subscription: "workers".into(),
            expected_generation: Some(generation),
        })
    };
    assert_eq!(
        rules_rpc
            .create_rule(request(
                wire::CreateRuleRequest {
                    scope: exact_scope(99),
                    name: "Stale".into(),
                    filter: Some(wire::RuleCreateFilter {
                        filter: Some(CreateFilter::MatchAll(true)),
                    }),
                    sql_action: None,
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    for (name, expr) in [
        ("Alpha", "user.tier = 'gold'"),
        ("Beta", "user.tier = 'silver'"),
        ("Gamma", "user.tier = 'bronze'"),
    ] {
        let mutation = rules_rpc
            .create_rule(request(
                wire::CreateRuleRequest {
                    scope: exact_scope(1),
                    name: name.into(),
                    filter: Some(wire::RuleCreateFilter {
                        filter: Some(CreateFilter::Sql(expr.into())),
                    }),
                    sql_action: Some("SET user.seen = TRUE".into()),
                },
                &token,
            ))
            .await?
            .into_inner();
        assert_eq!(mutation.generation, 1);
    }
    let got_beta = rules_rpc
        .get_rule(request(
            wire::GetRuleRequest {
                scope: exact_scope(1),
                name: "Beta".into(),
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(got_beta.name, "Beta");
    assert_eq!(got_beta.sql_action.as_deref(), Some("SET user.seen = TRUE"));
    assert_eq!(got_beta.generation, 1);

    let first_page = rules_rpc
        .list_rules(request(
            wire::ListRulesRequest {
                scope: exact_scope(1),
                page_size: 2,
                continuation: None,
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(first_page.rules.len(), 2);
    let cursor = first_page.continuation.expect("expected opaque cursor");
    let second_page = rules_rpc
        .list_rules(request(
            wire::ListRulesRequest {
                scope: exact_scope(1),
                page_size: 2,
                continuation: Some(cursor),
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(second_page.rules.len(), 2);
    assert!(second_page.continuation.is_none());

    rules_rpc
        .delete_rule(request(
            wire::DeleteRuleRequest {
                scope: exact_scope(1),
                name: "Gamma".into(),
            },
            &token,
        ))
        .await?;
    assert_eq!(
        rules_rpc
            .get_rule(request(
                wire::GetRuleRequest {
                    scope: exact_scope(1),
                    name: "Gamma".into(),
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );

    // Ordinary Atom Queue/Topic/Subscription Create (201) + Replace (200) and
    // Atom Rule Create/Get/Delete.
    assert!(
        atom.exchange(
            "PUT",
            "/atom-q?api-version=2024-05",
            "operator",
            ATOM_XML,
            QUEUE_XML
        )
        .await?
        .starts_with("HTTP/1.1 201 ")
    );
    let updated_q = QUEUE_XML.replace("<MaxDeliveryCount>14", "<MaxDeliveryCount>17");
    let replaced_q = atom
        .exchange(
            "PUT",
            "/atom-q?api-version=2024-05",
            "operator",
            REPLACE_XML,
            &updated_q,
        )
        .await?;
    assert!(
        replaced_q.starts_with("HTTP/1.1 200 ")
            && replaced_q.contains("<MaxDeliveryCount>17</MaxDeliveryCount>"),
        "{replaced_q}"
    );
    assert!(
        atom.exchange(
            "PUT",
            "/atom-t?api-version=2024-05",
            "operator",
            ATOM_XML,
            &topic_xml(1024, 128),
        )
        .await?
        .starts_with("HTTP/1.1 201 ")
    );
    assert!(
        atom.exchange(
            "PUT",
            "/atom-t?api-version=2024-05",
            "operator",
            REPLACE_XML,
            &topic_xml(1024, 64),
        )
        .await?
        .starts_with("HTTP/1.1 200 ")
    );
    assert!(
        atom.exchange(
            "PUT",
            "/atom-t/Subscriptions/plain?api-version=2024-05",
            "operator",
            ATOM_XML,
            SUBSCRIPTION_TRUE_XML,
        )
        .await?
        .starts_with("HTTP/1.1 201 ")
    );
    assert!(
        atom.exchange(
            "PUT",
            "/atom-t/Subscriptions/plain?api-version=2024-05",
            "operator",
            REPLACE_XML,
            SUBSCRIPTION_UPDATE_XML,
        )
        .await?
        .starts_with("HTTP/1.1 200 ")
    );
    assert!(
        atom.exchange(
            "PUT",
            "/events/Subscriptions/workers/Rules/AtomRule?api-version=2024-05",
            "operator",
            ATOM_XML,
            NAMED_RULE_XML,
        )
        .await?
        .starts_with("HTTP/1.1 201 ")
    );
    assert!(
        atom.exchange(
            "GET",
            "/events/Subscriptions/workers/Rules/AtomRule?api-version=2024-05&enrich=False",
            "operator",
            "",
            "",
        )
        .await?
        .starts_with("HTTP/1.1 200 ")
    );
    assert!(
        atom.exchange(
            "DELETE",
            "/events/Subscriptions/workers/Rules/AtomRule?api-version=2024-05",
            "operator",
            "",
            "",
        )
        .await?
        .starts_with("HTTP/1.1 200 ")
    );

    // Box 2 Profile 2A (Local Fjall): atomic initial SQL `$Default` on
    // subscription create + invalid SQL refusal + matching-only AMQP delivery.
    let before_2a = store.snapshot()?;
    let bad_sql_sub = subscription_sql_xml("user.region =");
    let bad_reply = atom
        .exchange(
            "PUT",
            "/events/Subscriptions/filtered?api-version=2024-05",
            "operator",
            ATOM_XML,
            &bad_sql_sub,
        )
        .await?;
    assert!(bad_reply.starts_with("HTTP/1.1 400 "), "{bad_reply}");
    assert_eq!(store.snapshot()?, before_2a);

    let west_sub = subscription_sql_xml("user.region = 'west'");
    let created_2a = atom
        .exchange(
            "PUT",
            "/events/Subscriptions/filtered?api-version=2024-05",
            "operator",
            ATOM_XML,
            &west_sub,
        )
        .await?;
    assert!(created_2a.starts_with("HTTP/1.1 201 "), "{created_2a}");
    publish_region_pair(
        amqp.address,
        "events",
        "events/subscriptions/filtered",
        "west",
    )
    .await?;

    // Box 2 Profile 2B (Local Fjall): advance clock so any delete-then-create
    // would overwrite `created_at`; verify replacement preserves `$Default`
    // identity, original `created_at`, live generation, and sibling bytes.
    clock.set(2_000);
    let workers_path = entity_path("events").subscription(&SubscriptionName::new("workers")?)?;
    let workers_default_key =
        keys::subscription_rule(&ns(), &workers_path, &RuleName::new("$Default")?);
    let workers_default_before = store.get(&workers_default_key)?.unwrap();

    let filtered_before = store.snapshot()?;
    let bad_default = DEFAULT_SQL_EAST_XML.replace("user.region = 'east'", "user.region =");
    let param_default =
        DEFAULT_SQL_EAST_XML.replace("<Parameters/>", "<Parameters><Value>7</Value></Parameters>");
    let action_default = DEFAULT_SQL_EAST_XML.replace(
        "</Filter>",
        concat!(
            "</Filter>",
            r#"<Action xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlRuleAction">"#,
            "<SqlExpression>SET user.tag = 'x'</SqlExpression><Parameters/></Action>",
        ),
    );
    for (target, body, status) in [
        (
            "/events/Subscriptions/filtered/Rules/$Default?api-version=2024-05",
            bad_default.as_str(),
            400,
        ),
        (
            "/events/Subscriptions/missing/Rules/$Default?api-version=2024-05",
            DEFAULT_SQL_EAST_XML,
            404,
        ),
        (
            "/events/Subscriptions/filtered/Rules/AtomRule?api-version=2024-05",
            NAMED_RULE_XML,
            501,
        ),
        (
            "/events/Subscriptions/filtered/Rules/$Default?api-version=2024-05",
            param_default.as_str(),
            501,
        ),
        (
            "/events/Subscriptions/filtered/Rules/$Default?api-version=2024-05",
            action_default.as_str(),
            501,
        ),
        // Match-all `$Default` on `workers` is not an actionless SQL rule -> 501.
        (
            "/events/Subscriptions/workers/Rules/$Default?api-version=2024-05",
            DEFAULT_SQL_EAST_XML,
            501,
        ),
    ] {
        let reply = atom
            .exchange("PUT", target, "operator", REPLACE_XML, body)
            .await?;
        assert!(
            reply.starts_with(&format!("HTTP/1.1 {status} ")),
            "{target} expected {status}, got: {reply}"
        );
        assert_eq!(store.snapshot()?, filtered_before);
    }

    let replaced_2b = atom
        .exchange(
            "PUT",
            "/events/Subscriptions/filtered/Rules/$Default?api-version=2024-05",
            "operator",
            REPLACE_XML,
            DEFAULT_SQL_EAST_XML,
        )
        .await?;
    assert!(
        replaced_2b.starts_with("HTTP/1.1 200 ")
            && replaced_2b.contains("user.region = &apos;east&apos;")
            && replaced_2b.contains("<CreatedAt>1970-01-01T00:00:01.000Z</CreatedAt>"),
        "{replaced_2b}"
    );
    let filtered_path = entity_path("events").subscription(&SubscriptionName::new("filtered")?)?;
    assert_eq!(
        handle
            .bind_entity(ns(), filtered_path.clone())
            .await?
            .generation(),
        1
    );
    assert_eq!(
        store.get(&workers_default_key)?.unwrap(),
        workers_default_before
    );
    publish_region_pair(
        amqp.address,
        "events",
        "events/subscriptions/filtered",
        "east",
    )
    .await?;

    amqp.finish().await?;
    atom.finish().await?;
    admin.finish().await?;
    stop_broker(broker).await;
    drop(store);

    // Durable Fjall reopen confirms final Box 2 state and sibling preservation.
    let reopened = provider.open()?;
    let default_name = RuleName::new("$Default")?;
    let raw = reopened
        .get(&keys::subscription_rule(
            &ns(),
            &filtered_path,
            &default_name,
        ))?
        .unwrap();
    assert_eq!(raw[0], domain::codec::rule::VALUE_FORMAT_V2);
    let machine = StateMachine::new(reopened.clone());
    let rules = machine.admin_rule_catalog(&ns(), &filtered_path)?;
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].name, default_name);
    assert_eq!(
        rules[0].filter,
        RuleFilter::Sql(SqlRuleFilter::new("user.region = 'east'"))
    );
    assert_eq!(rules[0].action, None);
    assert_eq!(rules[0].created_at, Timestamp::from_millis(1_000));
    assert_eq!(
        reopened.get(&workers_default_key)?.unwrap(),
        workers_default_before
    );
    assert!(
        machine
            .admin_queue(&ns(), &entity_path("atom-q"))?
            .is_some()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_exact_identity_opt_in_atom_deletes_and_mid_retirement_reopen() -> TestResult {
    let token = sign(claims("operator"));

    // Part A: plain local owner (`Broker::spawn`) refuses native lifecycle and
    // opt-in Atom delete wrappers pre-submission without mutating entities.
    {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(storage::MemoryStore::default()),
            ManualClock::at(1_000),
        ));
        let handle = broker.handle();
        handle
            .submit(
                ns(),
                entity_path("plain-q"),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await?;
        handle
            .submit(
                ns(),
                entity_path("plain-t"),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )
            .await?;
        handle
            .submit(
                ns(),
                entity_path("plain-t"),
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new("plain-sub")?,
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;

        let admin = RunningAdmin::start(handle.clone()).await?;
        let atom = RunningAtom::start(full_atom_handler(handle.clone())).await?;
        let mut entities = admin.entity_client().await?;
        assert_eq!(
            entities
                .get_entity_generation(request(
                    wire::GetEntityGenerationRequest {
                        namespace: "tenant".into(),
                        path: "plain-q".into(),
                        kind: wire::EntityKind::Queue as i32,
                        ..Default::default()
                    },
                    &token,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            entities
                .delete_entity(request(
                    wire::DeleteEntityRequest {
                        namespace: "tenant".into(),
                        path: "plain-q".into(),
                        kind: wire::EntityKind::Queue as i32,
                        expected_generation: Some(1),
                        listener_epoch: vec![1; admin_api::LIFECYCLE_EPOCH_BYTES],
                        ..Default::default()
                    },
                    &token,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        for target in [
            "/plain-q?api-version=2024-05",
            "/plain-t/Subscriptions/plain-sub?api-version=2024-05",
            "/plain-t?api-version=2024-05",
        ] {
            let reply = atom.exchange("DELETE", target, "operator", "", "").await?;
            assert!(reply.starts_with("HTTP/1.1 501 "), "{target}: {reply}");
        }
        assert!(
            atom.exchange(
                "GET",
                "/plain-q?api-version=2024-05&enrich=False",
                "operator",
                "",
                "",
            )
            .await?
            .starts_with("HTTP/1.1 200 ")
        );
        atom.finish().await?;
        admin.finish().await?;
        stop_broker(broker).await;
    }

    // Part B: local lifecycle owner on durable Fjall with held cleanup for
    // deterministic mid-retirement stop/reopen + replacement/sibling isolation.
    let provider = DurableProvider::temporary()?.preserving_failures();
    let raw_store = provider.open()?;
    let held_store = HoldDeletesStore::new(raw_store.clone());
    let broker = Broker::spawn_with_admin_retirement(
        LocalProposer::new(
            StateMachine::new(held_store.clone()),
            ManualClock::at(1_000),
        ),
        ns(),
    );
    let handle = broker.handle();

    let retire_path = entity_path("retire-me");
    let sibling_path = entity_path("sibling");
    let waiting_topic = entity_path("waiting-t");
    let busy_sub = waiting_topic.subscription(&SubscriptionName::new("busy")?)?;
    for path in [&retire_path, &sibling_path, &entity_path("atom-q")] {
        handle
            .submit(
                ns(),
                path.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await?;
    }
    handle
        .submit(
            ns(),
            retire_path.clone(),
            CommandKind::SendBatch {
                messages: (0..96)
                    .map(|i| MessageInput {
                        message_id: format!("retire-{i}"),
                        body: vec![7; 32],
                        ..Default::default()
                    })
                    .collect(),
            },
        )
        .await?;
    handle
        .submit(
            ns(),
            sibling_path.clone(),
            CommandKind::SendBatch {
                messages: (0..5)
                    .map(|i| MessageInput {
                        message_id: format!("sibling-{i}"),
                        body: vec![9; 16],
                        ..Default::default()
                    })
                    .collect(),
            },
        )
        .await?;
    handle
        .submit(
            ns(),
            waiting_topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await?;
    handle
        .submit(
            ns(),
            waiting_topic.clone(),
            CommandKind::CreateSubscription {
                name: SubscriptionName::new("busy")?,
                config: SubscriptionConfig::default(),
            },
        )
        .await?;
    handle
        .submit(
            ns(),
            waiting_topic,
            CommandKind::SendBatch {
                messages: (0..4)
                    .map(|i| MessageInput {
                        message_id: format!("busy-{i}"),
                        body: vec![5; 16],
                        ..Default::default()
                    })
                    .collect(),
            },
        )
        .await?;

    let old_retire_binding = handle.bind_entity(ns(), retire_path.clone()).await?;
    let old_busy_binding = handle.bind_entity(ns(), busy_sub.clone()).await?;
    held_store.hold_prefix(keys::message_prefix(&ns(), &retire_path));
    held_store.hold_prefix(keys::message_prefix(&ns(), &busy_sub));

    let admin = RunningAdmin::start(handle.clone()).await?;
    let atom = RunningAtom::start(full_atom_handler(handle.clone())).await?;
    let mut entities = admin.entity_client().await?;

    // Native GetEntityGeneration + wrong kind / stale gen / stale epoch
    // refusals retire nothing.
    let gen_reply = entities
        .get_entity_generation(request(
            wire::GetEntityGenerationRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(gen_reply.generation, 1);
    let old_epoch = gen_reply.listener_epoch;
    assert_eq!(old_epoch.len(), admin_api::LIFECYCLE_EPOCH_BYTES);

    let mut wrong_epoch = old_epoch.clone();
    wrong_epoch[0] ^= 0xff;
    for (req, expected_code) in [
        (
            wire::DeleteEntityRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Topic as i32,
                expected_generation: Some(1),
                listener_epoch: old_epoch.clone(),
                ..Default::default()
            },
            Code::NotFound,
        ),
        (
            wire::DeleteEntityRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Queue as i32,
                expected_generation: Some(2),
                listener_epoch: old_epoch.clone(),
                ..Default::default()
            },
            Code::FailedPrecondition,
        ),
        (
            wire::DeleteEntityRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Queue as i32,
                expected_generation: Some(1),
                listener_epoch: wrong_epoch,
                ..Default::default()
            },
            Code::FailedPrecondition,
        ),
    ] {
        assert_eq!(
            entities
                .delete_entity(request(req, &token))
                .await
                .unwrap_err()
                .code(),
            expected_code
        );
    }

    // Opt-in Atom DELETE for queue (`200`), subscription (`200`), and parent
    // topic while child is cleaning (`409 Conflict`).
    assert!(
        atom.exchange("DELETE", "/atom-q?api-version=2024-05", "operator", "", "")
            .await?
            .starts_with("HTTP/1.1 200 ")
    );
    assert!(
        atom.exchange(
            "DELETE",
            "/waiting-t/Subscriptions/busy?api-version=2024-05",
            "operator",
            "",
            "",
        )
        .await?
        .starts_with("HTTP/1.1 200 ")
    );
    let waiting_reply = atom
        .exchange(
            "DELETE",
            "/waiting-t?api-version=2024-05",
            "operator",
            "",
            "",
        )
        .await?;
    assert!(
        waiting_reply.starts_with("HTTP/1.1 409 "),
        "topic delete must wait while child cleanup is held: {waiting_reply}"
    );

    // Exact native DeleteEntity hides `retire-me` and immediately refuses new
    // admission.
    let hidden = entities
        .delete_entity(request(
            wire::DeleteEntityRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Queue as i32,
                expected_generation: Some(1),
                listener_epoch: old_epoch.clone(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(hidden.state, "hidden");
    assert_eq!(
        entities
            .get_entity(request(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "retire-me".into(),
                    ..Default::default()
                },
                &token,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        handle.bind_entity(ns(), retire_path.clone()).await,
        Err(SubmitError::Propose(BrokerError::EntityNotFound.into()))
    );

    // Stop mid-retirement and reopen clean durable Fjall store.
    atom.finish().await?;
    admin.finish().await?;
    stop_broker(broker).await;
    drop(held_store);
    drop(raw_store);

    let reopened = provider.open()?;
    let inspect = StateMachine::new(reopened.clone());
    assert!(inspect.admin_queue(&ns(), &retire_path)?.is_none());
    assert!(!inspect.retirement_complete(&old_retire_binding)?);
    assert!(!inspect.retirement_complete(&old_busy_binding)?);
    assert_eq!(inspect.ready_sequences(&ns(), &retire_path, 100)?.len(), 96);
    assert_eq!(inspect.ready_sequences(&ns(), &sibling_path, 10)?.len(), 5);

    // Successor broker resumes cleanup to completion without touching sibling.
    let successor = Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(reopened), ManualClock::at(2_000)),
        ns(),
    );
    let successor_handle = successor.handle();
    wait_for("mid-retirement cleanup completed after reopen", || {
        inspect
            .retirement_complete(&old_retire_binding)
            .unwrap_or(false)
            && inspect
                .retirement_complete(&old_busy_binding)
                .unwrap_or(false)
    })
    .await;

    let admin2 = RunningAdmin::start(successor_handle.clone()).await?;
    let atom2 = RunningAtom::start(full_atom_handler(successor_handle.clone())).await?;
    let mut entities2 = admin2.entity_client().await?;

    // Now that `busy` finished cleaning, Atom topic DELETE hides `waiting-t`.
    assert!(
        atom2
            .exchange(
                "DELETE",
                "/waiting-t?api-version=2024-05",
                "operator",
                "",
                "",
            )
            .await?
            .starts_with("HTTP/1.1 200 ")
    );

    // Recreate `retire-me` -> generation advances to 2 with a new listener
    // epoch; stale generation/epoch deletes cannot affect replacement or sibling.
    entities2
        .create_entity(request(
            wire::CreateEntityRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?;
    let next_gen = entities2
        .get_entity_generation(request(
            wire::GetEntityGenerationRequest {
                namespace: "tenant".into(),
                path: "retire-me".into(),
                kind: wire::EntityKind::Queue as i32,
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(next_gen.generation, 2);
    assert_ne!(next_gen.listener_epoch, old_epoch);

    for (expected_generation, listener_epoch) in [
        (1, old_epoch.clone()),
        (1, next_gen.listener_epoch),
        (2, old_epoch),
    ] {
        assert_eq!(
            entities2
                .delete_entity(request(
                    wire::DeleteEntityRequest {
                        namespace: "tenant".into(),
                        path: "retire-me".into(),
                        kind: wire::EntityKind::Queue as i32,
                        expected_generation: Some(expected_generation),
                        listener_epoch,
                        ..Default::default()
                    },
                    &token,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
    }
    assert!(
        entities2
            .get_entity(request(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "retire-me".into(),
                    ..Default::default()
                },
                &token,
            ))
            .await
            .is_ok()
    );
    assert_eq!(
        peek_ids(&successor_handle, &sibling_path)?.len(),
        5,
        "sibling queue messages must remain untouched across retirement and replacement"
    );

    atom2.finish().await?;
    admin2.finish().await?;
    stop_broker(successor).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capacity_routing_conservation_and_over_limit_refusals() -> TestResult {
    let token = sign(claims("operator"));

    // Part A: ordinary local route reports absent (`None`) capacity/usage and
    // refuses capacity requests pre-submission without finite fallback.
    {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(storage::MemoryStore::default()),
            ManualClock::at(1_000),
        ));
        let handle = broker.handle();
        let admin = RunningAdmin::start(handle.clone()).await?;
        let finite_atom = RunningAtom::start(FiniteTopicDefinitions::new(
            ns(),
            handle.clone(),
            classify_admin_error,
        ))
        .await?;
        let mut entities = admin.entity_client().await?;
        let created = entities
            .create_entity(request(
                wire::CreateEntityRequest {
                    namespace: "tenant".into(),
                    path: "ordinary-t".into(),
                    kind: wire::EntityKind::Topic as i32,
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner();
        assert_eq!(created.max_size_bytes, None);
        assert_eq!(created.used_logical_bytes, None);
        assert_eq!(
            entities
                .create_entity(request(
                    wire::CreateEntityRequest {
                        namespace: "tenant".into(),
                        path: "cap-t".into(),
                        kind: wire::EntityKind::Topic as i32,
                        max_size_bytes: Some(2048 * 1024 * 1024),
                        ..Default::default()
                    },
                    &token,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert!(
            finite_atom
                .exchange(
                    "PUT",
                    "/ordinary-t?api-version=2024-05",
                    "operator",
                    ATOM_XML,
                    &topic_xml(2048, 128),
                )
                .await?
                .starts_with("HTTP/1.1 501 ")
        );
        assert!(
            finite_atom
                .exchange(
                    "GET",
                    "/ordinary-t?api-version=2024-05&enrich=False",
                    "operator",
                    "",
                    "",
                )
                .await?
                .starts_with("HTTP/1.1 501 ")
        );
        finite_atom.finish().await?;
        admin.finish().await?;
        stop_broker(broker).await;
    }

    // Part B1: selected Finite-Topic owner reports configured zero usage
    // (`Some(0)`) distinct from `None`, refuses native CreateEntity and
    // mismatched resize pre-submission.
    {
        const LIMIT_2G: u64 = 2048 * 1024 * 1024;
        let dir = TempDir::new()?;
        let ledger = TopicLedger::create_fjall_with_limit(
            dir.path(),
            ns(),
            entity_path("orders"),
            NonZeroU64::new(LIMIT_2G),
        )?;
        let broker = Broker::spawn_finite_topic(ledger, ManualClock::at(1_000))?;
        let handle = broker.handle();
        let admin = RunningAdmin::start(handle.clone()).await?;
        let finite_atom = RunningAtom::start(FiniteTopicDefinitions::new(
            ns(),
            handle.clone(),
            classify_admin_error,
        ))
        .await?;
        let mut entities = admin.entity_client().await?;

        assert_eq!(
            entities
                .create_entity(request(
                    wire::CreateEntityRequest {
                        namespace: "tenant".into(),
                        path: "orders".into(),
                        kind: wire::EntityKind::Topic as i32,
                        ..Default::default()
                    },
                    &token,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert!(
            finite_atom
                .exchange(
                    "PUT",
                    "/orders?api-version=2024-05",
                    "operator",
                    ATOM_XML,
                    &topic_xml(1024, 128),
                )
                .await?
                .starts_with("HTTP/1.1 501 ")
        );
        assert!(
            finite_atom
                .exchange(
                    "PUT",
                    "/orders?api-version=2024-05",
                    "operator",
                    ATOM_XML,
                    &topic_xml(2048, 128),
                )
                .await?
                .starts_with("HTTP/1.1 201 ")
        );
        // Mismatched resize refuses pre-submission (`501`) leaving 128 KiB intact.
        assert!(
            finite_atom
                .exchange(
                    "PUT",
                    "/orders?api-version=2024-05",
                    "operator",
                    REPLACE_XML,
                    &topic_xml(1024, 64),
                )
                .await?
                .starts_with("HTTP/1.1 501 ")
        );
        let got = entities
            .get_entity(request(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner();
        assert_eq!(got.max_size_bytes, Some(LIMIT_2G));
        assert_eq!(got.used_logical_bytes, Some(0));
        assert_eq!(got.max_message_bytes, Some(128 * 1024));

        let listed = entities
            .list_entities(request(
                wire::ListEntitiesRequest {
                    namespace: "tenant".into(),
                    selection: wire::EntitySelection::Topics as i32,
                    page_size: 10,
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner();
        assert_eq!(listed.entities.as_slice(), std::slice::from_ref(&got));

        finite_atom.finish().await?;
        admin.finish().await?;
        stop_broker(broker).await;
    }

    // Part B2: tight-quota finite Fjall topic proving atomic over-limit fan-out
    // refusal and exact byte conservation across send, settlement, expiry, and
    // mid-retirement reopen back to `Some(0)`.
    let dir = TempDir::new()?;
    let topic = entity_path("events");
    let settle_cfg = SubscriptionConfig::default();
    let expire_cfg = SubscriptionConfig {
        default_time_to_live_millis: Some(500),
        dead_lettering_on_message_expiration: false,
        ..SubscriptionConfig::default()
    };
    let retire_cfg = SubscriptionConfig::default();
    let msg1 = finite_message("msg-1", 800);
    let msg2 = finite_message("msg-2", 800);
    let one_fanout = measure_finite_topic_usage(
        &[
            ("settle", settle_cfg),
            ("expire", expire_cfg),
            ("retire", retire_cfg),
        ],
        &[&msg1],
    )?;
    assert!(one_fanout > 0);
    let limit = NonZeroU64::new(one_fanout + 128).unwrap();
    let clock = SteppedHideClock::at(1_000);
    let ledger =
        TopicLedger::create_fjall_with_limit(dir.path(), ns(), topic.clone(), Some(limit))?;
    let broker = Broker::spawn_finite_topic(ledger, clock.clone())?;
    let handle = broker.handle();
    let admin = RunningAdmin::start(handle.clone()).await?;
    let mut entities = admin.entity_client().await?;

    handle
        .submit(
            ns(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await?;
    for (name, config) in [
        ("settle", settle_cfg),
        ("expire", expire_cfg),
        ("retire", retire_cfg),
    ] {
        handle
            .submit(
                ns(),
                topic.clone(),
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new(name)?,
                    config,
                },
            )
            .await?;
    }
    let settle_path = topic.subscription(&SubscriptionName::new("settle")?)?;
    let expire_path = topic.subscription(&SubscriptionName::new("expire")?)?;
    let retire_path = topic.subscription(&SubscriptionName::new("retire")?)?;

    // Fresh empty topic reports configured zero usage.
    let empty_read = entities
        .get_entity(request(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(empty_read.max_size_bytes, Some(limit.get()));
    assert_eq!(empty_read.used_logical_bytes, Some(0));

    // Send: fans out to all 3 subscriptions and charges exact bytes.
    let topic_binding = handle.bind_entity(ns(), topic.clone()).await?;
    handle
        .submit_bound(topic_binding.clone(), send_content(&msg1)?)
        .await?;
    let after_send = entities
        .get_entity(request(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner()
        .used_logical_bytes
        .unwrap();
    assert_eq!(after_send, one_fanout);

    // Atomic over-limit fan-out refusal: neither subscription receives `msg-2`
    // and logical usage stays unchanged.
    assert!(matches!(
        handle.submit_bound(topic_binding, send_content(&msg2)?).await,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::RetainedCapacityExceeded {
                limit: refused_limit,
                ..
            }
        ))) if refused_limit == limit.get()
    ));
    for sub in [&settle_path, &expire_path, &retire_path] {
        assert_eq!(peek_ids(&handle, sub)?, ["msg-1"]);
    }
    assert_eq!(
        entities
            .get_entity(request(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "events".into(),
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner()
            .used_logical_bytes,
        Some(after_send)
    );

    // Settlement on `settle` releases its copy's charged bytes.
    let settle_binding = handle.bind_entity(ns(), settle_path).await?;
    let CommandOutcome::Received(Some(delivery)) = handle
        .submit_bound(
            settle_binding.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
        )
        .await?
    else {
        panic!("expected message on settle subscription");
    };
    let lock = delivery.lock.expect("peek-lock token");
    handle
        .submit_bound(
            settle_binding,
            CommandKind::Complete {
                sequence: delivery.sequence,
                lock_token: lock.token,
            },
        )
        .await?;
    let after_settle = entities
        .get_entity(request(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner()
        .used_logical_bytes
        .unwrap();
    assert!(after_settle > 0 && after_settle < after_send);

    // Expiry on `expire` (TTL = 500ms, dead_lettering_on_message_expiration =
    // false) deletes the copy and releases its charged bytes.
    clock.set(2_000);
    let report = TimerWorker::new(&handle).sweep_once()?;
    assert_eq!(report.commands_failed, 0);
    assert_eq!(report.messages_dead_lettered, 0);
    assert_eq!(report.messages_deleted, 1);
    assert!(peek_ids(&handle, &expire_path)?.is_empty());
    let after_expire = entities
        .get_entity(request(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner()
        .used_logical_bytes
        .unwrap();
    assert!(after_expire > 0 && after_expire < after_settle);

    // Retirement of `retire` held mid-cleanup behind clock floor, then reopened
    // to finish cleanup and conserve usage back to `Some(0)`.
    let retire_binding = handle.bind_entity(ns(), retire_path).await?;
    clock.arm_hide_only();
    let RetirementStart::Hidden(receipt) = handle
        .admin_retire(EntityBindingKind::Subscription, retire_binding)
        .await?
    else {
        panic!("expected subscription hide");
    };
    assert_eq!(
        handle.admin_retirement_status(receipt.clone()).await?,
        RetirementStatus::Cleaning
    );

    admin.finish().await?;
    stop_broker(broker).await;

    let reopened_mid = TopicLedger::reopen_fjall(dir.path(), ns(), topic.clone())?;
    assert_eq!(reopened_mid.usage()?.bytes(), after_expire);
    let successor = Broker::spawn_finite_topic(reopened_mid, ManualClock::at(3_000))?;
    let successor_handle = successor.handle();
    timeout(WAIT, async {
        loop {
            if successor_handle
                .admin_retirement_status(receipt.clone())
                .await?
                == RetirementStatus::Complete
            {
                return Ok::<_, server::RetirementError>(());
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;

    let admin2 = RunningAdmin::start(successor_handle).await?;
    let mut entities2 = admin2.entity_client().await?;
    let conserved = entities2
        .get_entity(request(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                path: "events".into(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(conserved.max_size_bytes, Some(limit.get()));
    assert_eq!(conserved.used_logical_bytes, Some(0));

    admin2.finish().await?;
    stop_broker(successor).await;

    let final_reopen = TopicLedger::reopen_fjall(dir.path(), ns(), topic)?;
    assert_eq!(final_reopen.max_size_bytes(), Some(limit));
    assert_eq!(final_reopen.usage()?.bytes(), 0);
    assert_eq!(final_reopen.usage()?.charges(), 0);
    Ok(())
}

#[cfg(feature = "capacity-conservation-test-support")]
#[tokio::test]
async fn finite_queue_over_limit_resize_refuses_atomically() -> TestResult {
    use domain::{
        DurableProposal, RawMessage, capacity_conservation::CapacityHarness,
        capacity_fence::CapacityIntent, retained_accounting::CapacityOwner,
    };

    let provider = DurableProvider::temporary()?.preserving_failures();
    let store = provider.open()?;
    let queue_path = entity_path("finite-q");
    let two_mib = 2 * QUEUE_CAPACITY_GRANULARITY_BYTES;
    let owner = CapacityOwner::new(ns(), queue_path.clone(), 1)?;
    let create_intent = CapacityIntent::capture(
        owner,
        DurableProposal::unbound(Command::new(
            ns(),
            queue_path.clone(),
            Timestamp::from_millis(1_000),
            CommandKind::CreateQueue {
                config: QueueConfig {
                    capacity: QueueCapacity::Finite {
                        max_size_bytes: two_mib,
                    },
                    ..QueueConfig::default()
                },
            },
        )),
    )?;
    let harness = CapacityHarness::create(store.clone(), &create_intent)?;
    let broker = Broker::spawn_capacity_test(server::CapacityTestProposer::new(
        harness,
        ManualClock::at(1_000),
    ));
    let handle = broker.handle();
    let binding = handle.bind_entity(ns(), queue_path.clone()).await?;

    // Store ~1.1 MiB (> 1 MiB) so shrinking to 1 MiB must refuse atomically.
    for _ in 0..5 {
        handle
            .submit_bound(
                binding.clone(),
                CommandKind::SendContent {
                    content: MessageContent::Raw(RawMessage {
                        body: vec![0x5a; 220 * 1024],
                        ..RawMessage::default()
                    }),
                },
            )
            .await?;
    }
    let before = store.snapshot()?;
    let result = handle
        .submit(
            ns(),
            queue_path,
            CommandKind::UpdateQueue {
                update: QueueConfigUpdate {
                    capacity: Some(QueueCapacity::Finite {
                        max_size_bytes: QUEUE_CAPACITY_GRANULARITY_BYTES,
                    }),
                    ..QueueConfigUpdate::default()
                },
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(SubmitError::Propose(ProposeError::Broker(
            BrokerError::RetainedCapacityExceeded { committed, limit }
        ))) if limit == QUEUE_CAPACITY_GRANULARITY_BYTES && committed > limit
    ));
    assert_eq!(store.snapshot()?, before);

    stop_broker(broker).await;
    Ok(())
}
