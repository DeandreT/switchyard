use std::{process::Stdio, sync::Arc, time::Duration};

use admin_api::atom::{
    https::{Configuration, HttpsListener},
    subscription::SubscriptionDefinitions,
};
use auth::{JwtPolicy, ResourceScope};
use domain::{
    CommandKind, CommandOutcome, EntityPath, NamespaceName, QueueConfig, ReceiveMode, StateMachine,
    SubscriptionConfig, SubscriptionName, TopicConfig, keys,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use server::{Broker, BrokerHandle, LocalProposer, ManualClock, classify_admin_error};
use sha2::{Digest, Sha256};
use storage::StateStore;
use testkit::{DurableProvider, MemoryProvider, StoreProvider};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    process::Command,
};
use tokio_rustls::TlsConnector;

#[allow(dead_code)]
mod admin_tls;
#[path = "atom_queue_delete/mod.rs"]
mod queue_delete;
#[path = "atom_rule_reads/mod.rs"]
mod rule_reads;
#[path = "atom_rule_writes/mod.rs"]
mod rule_writes;
#[path = "atom_subscription_definitions/mod.rs"]
mod subscription_definitions;
#[path = "atom_subscription_delete/mod.rs"]
mod subscription_delete;
#[path = "atom_topic_delete/mod.rs"]
mod topic_delete;

const IO_LIMIT: Duration = Duration::from_secs(15);
const BODY: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>",
    "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>",
    "<DuplicateDetectionHistoryTimeWindow>PT2M</DuplicateDetectionHistoryTimeWindow>",
    "<DefaultMessageTimeToLive>PT10S</DefaultMessageTimeToLive>",
    "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
    "<MaxDeliveryCount>14</MaxDeliveryCount></QueueDescription></content></entry>",
);

struct Fixture {
    listener: HttpsListener,
    broker: Broker,
    port: u16,
    cert: rcgen::Certificate,
}

impl Fixture {
    async fn open<S: StateStore>(store: S) -> Self {
        let namespace = NamespaceName::new("tenant").unwrap();
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(store),
            ManualClock::at(1),
        ));
        let handler =
            SubscriptionDefinitions::new(namespace, broker.handle(), classify_admin_error);
        Self::with_handler(broker, handler).await
    }

    async fn with_handler(broker: Broker, handler: impl admin_api::atom::https::Handler) -> Self {
        Self::with_policy(broker, handler, admin_tls::policy()).await
    }

    async fn with_policy(
        broker: Broker,
        handler: impl admin_api::atom::https::Handler,
        policy: serde_json::Value,
    ) -> Self {
        Self::with_policy_and_limits(broker, handler, policy, Default::default()).await
    }

    async fn with_policy_and_limits(
        broker: Broker,
        handler: impl admin_api::atom::https::Handler,
        policy: serde_json::Value,
        limits: admin_api::atom::https::Limits,
    ) -> Self {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let namespace = NamespaceName::new("tenant").unwrap();
        let cfg = Configuration::new(
            cert.pem().as_bytes(),
            key_pair.serialize_pem().as_bytes(),
            JwtPolicy::from_json(&policy.to_string()).unwrap(),
            namespace.clone(),
            ResourceScope::parse(admin_tls::ROOT).unwrap(),
        )
        .unwrap()
        .with_limits(limits)
        .unwrap();
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = socket.local_addr().unwrap().port();
        let listener = HttpsListener::with_handler(socket, cfg, Arc::new(handler));
        Self {
            listener,
            broker,
            port,
            cert,
        }
    }

    fn client(&self) -> TlsConnector {
        let mut roots = RootCertStore::empty();
        roots.add(self.cert.der().clone()).unwrap();
        TlsConnector::from(Arc::new(
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        ))
    }

    async fn finish(mut self) {
        tokio::time::timeout(IO_LIMIT, self.listener.finish())
            .await
            .unwrap();
        assert!(self.listener.take_failure().is_none());
        drop(self.broker);
    }
}

async fn exchange(
    client: &TlsConnector,
    port: u16,
    verb: &str,
    path: &str,
    who: &str,
    extra: &str,
    body: &str,
) -> String {
    let token = admin_tls::sign(admin_tls::claims(who));
    tokio::time::timeout(IO_LIMIT, async {
        let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut stream = client.connect(ServerName::try_from("127.0.0.1").unwrap(), tcp).await.unwrap();
        let request = format!(
            "{verb} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n{extra}\r\n{body}",
            body.len(),
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = Vec::new();
        stream.take(256 * 1024).read_to_end(&mut reply).await.unwrap();
        String::from_utf8(reply).unwrap()
    }).await.unwrap()
}

async fn ordinary_queue<P: StoreProvider>(provider: P) {
    let store = provider.open().unwrap();
    let before = store.snapshot().unwrap();
    let mut fixture = Fixture::open(store.clone()).await;
    let client = fixture.client();
    let port = fixture.port;
    let namespace = NamespaceName::new("tenant").unwrap();
    let path = EntityPath::new("orders").unwrap();
    let unsupported = EntityPath::new("unsupported").unwrap();
    let broker = fixture.broker.handle();
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let put = "/orders?api-version=2024-05";
        let get = "/orders?api-version=2024-05&enrich=False";
        let media = "Content-Type: application/atom+xml\r\n";
        let reply = exchange(&client, port, "PUT", put, "sender", media, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 403 "), "{reply}");
        let wrong = "/other?api-version=2024-05";
        let conditional = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
        let reply = exchange(&client, port, "PUT", wrong, "entity", media, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 403 "), "{reply}");
        let reply = exchange(&client, port, "PUT", wrong, "operator", conditional, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 404 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), before);
        let reply = exchange(&client, port, "PUT", put, "entity", media, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 201 "), "{reply}");
        let reply = exchange(&client, port, "GET", get, "entity", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ")
                && reply.contains("<MaxDeliveryCount>14</MaxDeliveryCount>"),
            "{reply}"
        );
        let send = CommandKind::Send {
            message_id: "locked-message".into(),
            body: b"unchanged".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        };
        let CommandOutcome::Sent { sequence } = broker
            .submit(namespace.clone(), path.clone(), send.clone())
            .await
            .unwrap()
        else {
            panic!("expected stored message");
        };
        assert_eq!(sequence.as_u64(), 1);
        let outcome = broker
            .submit(
                namespace.clone(),
                path.clone(),
                CommandKind::Receive {
                    mode: ReceiveMode::PeekLock,
                    lock_duration_millis: None,
                    session: None,
                },
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, CommandOutcome::Received(Some(delivery)) if delivery.lock.is_some())
        );
        broker
            .submit(
                namespace.clone(),
                unsupported.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        max_message_bytes: 123,
                        ..QueueConfig::default()
                    },
                },
            )
            .await
            .unwrap();
        let active = store.snapshot().unwrap();
        let reply = exchange(&client, port, "PUT", put, "entity", media, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 409 "), "{reply}");
        let reply = exchange(&client, port, "DELETE", put, "entity", "", "").await;
        assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        let reply = exchange(
            &client,
            port,
            "GET",
            "/$Resources/Queues?api-version=2024-05&enrich=False",
            "operator",
            "",
            "",
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        for invalid in [
            "Content-Type: application/atom+xml\r\nIf-Match: \"unverified\"\r\n",
            "Content-Type: application/atom+xml\r\nIf-Match: *\r\nIf-Match: *\r\n",
        ] {
            let reply = exchange(&client, port, "PUT", put, "entity", invalid, BODY).await;
            assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        }
        let invalid = BODY.replace(
            "</QueueDescription>",
            "<ForwardTo>other</ForwardTo></QueueDescription>",
        );
        let reply = exchange(&client, port, "PUT", put, "entity", conditional, &invalid).await;
        assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        let declaration = format!("<?xml version=\"1.0\" standalone=\"sometimes\"?>{BODY}");
        let reply = exchange(
            &client,
            port,
            "PUT",
            put,
            "entity",
            conditional,
            &declaration,
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        let invalid_lock = BODY.replace(">PT1M<", ">PT1S<");
        let reply = exchange(
            &client,
            port,
            "PUT",
            put,
            "entity",
            conditional,
            &invalid_lock,
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        let stored = BODY.replace(
            "<RequiresDuplicateDetection>true",
            "<RequiresDuplicateDetection>false",
        );
        let reply = exchange(
            &client,
            port,
            "PUT",
            "/unsupported?api-version=2024-05",
            "operator",
            conditional,
            &stored,
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 501 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), active);
        let change = BODY.replace(">14<", ">17<");
        let reply = exchange(&client, port, "PUT", put, "entity", conditional, &change).await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ")
                && reply.contains("<MaxDeliveryCount>17</MaxDeliveryCount>"),
            "{reply}"
        );
        let after = store.snapshot().unwrap();
        let config_keys = [
            keys::queue_config(&namespace, &path),
            keys::queue_config(&namespace, &path.dead_letter_queue().unwrap()),
        ];
        let retained = |snapshot: &storage::StoreSnapshot| {
            snapshot
                .entries()
                .iter()
                .filter(|(key, _)| !config_keys.contains(key))
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(retained(&after), retained(&active));
        assert_eq!(
            broker
                .submit(namespace.clone(), path.clone(), send)
                .await
                .unwrap(),
            CommandOutcome::DuplicateSuppressed {
                sequence: domain::SequenceNumber::new(2)
            },
        );
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
    let reopened = machine
        .admin_queue(&namespace, &path)
        .unwrap()
        .unwrap()
        .config;
    assert_eq!(
        reopened,
        QueueConfig {
            lock_duration_millis: 60_000,
            default_time_to_live_millis: Some(10_000),
            max_delivery_count: 17,
            requires_duplicate_detection: true,
            duplicate_detection_history_millis: 120_000,
            dead_lettering_on_message_expiration: false,
            ..QueueConfig::default()
        }
    );
    let locked = machine
        .message(&namespace, &path, domain::SequenceNumber::new(1))
        .unwrap()
        .unwrap();
    assert_eq!(locked.body, b"unchanged");
    assert!(matches!(locked.state, domain::MessageState::Locked { .. }));
}

#[tokio::test]
async fn real_https_queue_definitions_on_memory_and_reopened_fjall() {
    ordinary_queue(MemoryProvider::new()).await;
    ordinary_queue(DurableProvider::temporary().unwrap().preserving_failures()).await;
}

#[tokio::test]
#[ignore = "requires the two approved .NET pin builds and custody arguments"]
async fn pinned_clients_create_get_and_update_on_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let fixture = Fixture::open(provider.open().unwrap()).await;
    run_pinned_clients(fixture, "queue-definitions").await;
    let machine = StateMachine::new(provider.open().unwrap());
    for selector in ["declared-current", "previous"] {
        let queue = machine
            .admin_queue(
                &NamespaceName::new("tenant").unwrap(),
                &EntityPath::new(format!("sdk-queue-{selector}")).unwrap(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(queue.config.max_delivery_count, 17);
        assert_eq!(queue.config.default_time_to_live_millis, None);
    }
}

async fn run_pinned_clients(mut fixture: Fixture, mode: &'static str) {
    let args_variable = match mode {
        "topic-definitions" => "SWITCHYARD_ATOM_TOPIC_SDK_ARGS",
        "subscription-definitions" | "subscription-delete" => {
            "SWITCHYARD_ATOM_SUBSCRIPTION_SDK_ARGS"
        }
        "topic-delete" => "SWITCHYARD_ATOM_TOPIC_DELETE_SDK_ARGS",
        "rule-reads" => "SWITCHYARD_ATOM_RULE_READ_SDK_ARGS",
        "rule-writes" => "SWITCHYARD_ATOM_RULE_WRITE_SDK_ARGS",
        _ => "SWITCHYARD_ATOM_QUEUE_SDK_ARGS",
    };
    let raw = std::env::var(args_variable).unwrap();
    let args: Vec<Vec<String>> = serde_json::from_str(&raw).unwrap();
    assert_eq!(args.len(), 2);
    let retirement = fixture.listener.retirement_handle();
    let port = fixture.port;
    let pin = format!("{:x}", Sha256::digest(fixture.cert.der()));
    let clients = async {
        for (entry, selector) in args.into_iter().zip(["declared-current", "previous"]) {
            assert_eq!(entry.len(), 6);
            assert!(std::path::Path::new(&entry[0]).is_absolute() && entry[1] == selector);
            let random =
                ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new()).unwrap();
            let nonce: String = random.expose().iter().map(|b| format!("{b:02x}")).collect();
            let mut command = Command::new("dotnet");
            command
                .args(&entry)
                .arg(mode)
                .stdin(Stdio::null())
                .kill_on_drop(true)
                .env("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false")
                .env("SWITCHYARD_SDK_NONCE", nonce)
                .env(
                    "SWITCHYARD_ATOM_QUEUE_ENDPOINT",
                    format!("https://127.0.0.1:{port}"),
                )
                .env("SWITCHYARD_ATOM_QUEUE_LEAF_SHA256", &pin)
                .env(
                    "SWITCHYARD_ATOM_QUEUE_TOKEN",
                    admin_tls::sign(admin_tls::claims("operator")),
                )
                .env_remove("SWITCHYARD_SDK_DIAGNOSTICS");
            let mut child = command.spawn().unwrap();
            let status = match tokio::time::timeout(Duration::from_secs(45), child.wait()).await {
                Ok(status) => status.unwrap(),
                Err(_) => {
                    child.kill().await.unwrap();
                    panic!("pinned SDK timed out: {selector}");
                }
            };
            assert!(status.success(), "pinned SDK failed: {selector}");
        }
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), clients);
    fixture.finish().await;
}

const TOPIC_BODY: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>",
    "<DuplicateDetectionHistoryTimeWindow>PT2M</DuplicateDetectionHistoryTimeWindow>",
    "<MaxMessageSizeInKilobytes>256</MaxMessageSizeInKilobytes>",
    "</TopicDescription></content></entry>",
);

fn children() -> [(SubscriptionName, SubscriptionConfig); 2] {
    [("first", Some(42_000), 23), ("second", None, 14)].map(|(name, ttl, count)| {
        (
            SubscriptionName::new(name).unwrap(),
            SubscriptionConfig {
                default_time_to_live_millis: ttl,
                max_delivery_count: count,
                ..SubscriptionConfig::default()
            },
        )
    })
}

async fn create_children(broker: &BrokerHandle, namespace: &NamespaceName, topic: &EntityPath) {
    for (name, config) in children() {
        broker
            .submit(
                namespace.clone(),
                topic.clone(),
                CommandKind::CreateSubscription { name, config },
            )
            .await
            .unwrap();
    }
}

fn assert_children(
    machine: &StateMachine<impl StateStore>,
    ns: &NamespaceName,
    topic: &EntityPath,
) {
    for (name, expected) in children() {
        let path = topic.subscription(&name).unwrap();
        let shadow = path.dead_letter_queue().unwrap();
        assert_eq!(
            machine
                .admin_subscription(ns, topic, &name)
                .unwrap()
                .unwrap()
                .config,
            expected
        );
        for path in [path, shadow] {
            assert_eq!(
                machine
                    .queue_config(ns, &path)
                    .unwrap()
                    .unwrap()
                    .max_message_bytes,
                32 * 1024
            );
        }
    }
}

async fn ordinary_topic<P: StoreProvider>(provider: P) {
    let store = provider.open().unwrap();
    let mut fixture = Fixture::open(store.clone()).await;
    let client = fixture.client();
    let port = fixture.port;
    let ns = NamespaceName::new("tenant").unwrap();
    let path = EntityPath::new("events").unwrap();
    let orders = EntityPath::new("orders").unwrap();
    let broker = fixture.broker.handle();
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let create = "Content-Type: application/atom+xml\r\n";
        let update = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
        let put = "/events?api-version=2021-05";
        let get = "/events?api-version=2021-05&enrich=False";
        let empty = store.snapshot().unwrap();
        let response = exchange(&client, port, "PUT", put, "entity", create, TOPIC_BODY).await;
        assert!(response.starts_with("HTTP/1.1 403 "), "{response}");
        let response = exchange(&client, port, "PUT", put, "operator", update, TOPIC_BODY).await;
        assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
        let escaped = "/events%40east?api-version=2021-05";
        let response = exchange(
            &client, port, "PUT", escaped, "operator", create, TOPIC_BODY,
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 400 "), "{response}");
        assert_eq!(store.snapshot().unwrap(), empty);
        broker
            .submit(
                ns.clone(),
                EntityPath::new("events@east").unwrap(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )
            .await
            .unwrap();
        let response = exchange(
            &client,
            port,
            "GET",
            "/events%40east?api-version=2021-05&enrich=False",
            "operator",
            "",
            "",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 501 "), "{response}");
        let response = exchange(&client, port, "PUT", put, "operator", create, TOPIC_BODY).await;
        assert!(response.starts_with("HTTP/1.1 201 "), "{response}");
        assert!(response.contains("<TopicDescription "), "{response}");
        create_children(&broker, &ns, &path).await;
        broker
            .submit(
                ns.clone(),
                orders,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await
            .unwrap();
        let before = store.snapshot().unwrap();
        let change = TOPIC_BODY.replace(">256<", ">32<");
        let unsupported = change.replace(
            "</TopicDescription>",
            "<EnablePartitioning>true</EnablePartitioning></TopicDescription>",
        );
        let immutable = change.replace(">PT2M<", ">PT3M<");
        let finite = change.replace(
            "</TopicDescription>",
            "<MaxSizeInMegabytes>2048</MaxSizeInMegabytes></TopicDescription>",
        );
        for body in [&unsupported, &immutable, &finite] {
            let response = exchange(&client, port, "PUT", put, "operator", update, body).await;
            assert!(response.starts_with("HTTP/1.1 400 "), "{response}");
            assert_eq!(store.snapshot().unwrap(), before);
        }
        let response = exchange(
            &client,
            port,
            "PUT",
            "/orders?api-version=2024-05",
            "operator",
            update,
            &change,
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
        let response = exchange(&client, port, "PUT", put, "operator", update, BODY).await;
        assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
        assert_eq!(store.snapshot().unwrap(), before);
        let response = exchange(&client, port, "PUT", put, "operator", update, &change).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let response = exchange(&client, port, "GET", get, "operator", "", "").await;
        assert!(
            response.starts_with("HTTP/1.1 200 ")
                && response.contains("<MaxMessageSizeInKilobytes>32</MaxMessageSizeInKilobytes>"),
            "{response}"
        );
        for unavailable in [
            "MaxSizeInMegabytes",
            "CountDetails",
            "SubscriptionCount",
            "SizeInBytes",
        ] {
            assert!(!response.contains(unavailable), "{response}");
        }
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
    let config = machine.admin_topic(&ns, &path).unwrap().unwrap().config;
    assert_eq!(config.max_message_bytes, 32 * 1024);
    assert_eq!(config.duplicate_detection_history_millis, 120_000);
    assert_children(&machine, &ns, &path);
}

#[tokio::test]
async fn real_https_topic_definitions_propagate_child_size_on_memory_and_reopened_fjall() {
    ordinary_topic(MemoryProvider::new()).await;
    ordinary_topic(DurableProvider::temporary().unwrap().preserving_failures()).await;
}

#[tokio::test]
#[ignore = "requires the two approved .NET pin builds and custody arguments"]
async fn pinned_topic_clients_propagate_child_size_on_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let fixture = Fixture::open(provider.open().unwrap()).await;
    let broker = fixture.broker.handle();
    let namespace = NamespaceName::new("tenant").unwrap();
    for selector in ["declared-current", "previous"] {
        let path = EntityPath::new(format!("sdk-propagation-{selector}")).unwrap();
        broker
            .submit(
                namespace.clone(),
                path.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig {
                        max_message_bytes: 256 * 1024,
                        ..TopicConfig::default()
                    },
                },
            )
            .await
            .unwrap();
        create_children(&broker, &namespace, &path).await;
    }
    run_pinned_clients(fixture, "topic-definitions").await;
    let machine = StateMachine::new(provider.open().unwrap());
    for selector in ["declared-current", "previous"] {
        let path = EntityPath::new(format!("sdk-topic-{selector}")).unwrap();
        let config = machine
            .admin_topic(&namespace, &path)
            .unwrap()
            .unwrap()
            .config;
        assert_eq!(config.max_message_bytes, 64 * 1024);
        assert_eq!(config.default_time_to_live_millis, None);
        assert!(config.requires_duplicate_detection);
        assert_eq!(config.duplicate_detection_history_millis, 120_000);
        let path = EntityPath::new(format!("sdk-propagation-{selector}")).unwrap();
        let config = machine
            .admin_topic(&namespace, &path)
            .unwrap()
            .unwrap()
            .config;
        assert_eq!(config.default_time_to_live_millis, Some(10_000));
        assert_eq!(config.max_message_bytes, 32 * 1024);
        assert_children(&machine, &namespace, &path);
    }
}
