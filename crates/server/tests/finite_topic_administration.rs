//! The isolated finite owner behind native reads and real Atom HTTPS.
use std::{error::Error, num::NonZeroU64, process::Stdio, sync::Arc, time::Duration};

use admin_api::{
    atom::{
        https::{Configuration, HttpsListener},
        topic::FiniteTopicDefinitions,
    },
    wire,
};
use auth::{JwtPolicy, ResourceScope};
use domain::{
    CommandKind, CommandOutcome, EntityPath, NamespaceName, SubscriptionConfig, SubscriptionName,
    TopicConfig, topic_accounting::TopicLedger,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use server::{
    AdminListenerService, AdminTlsConfig, Broker, BrokerHandle, ManualClock, classify_admin_error,
};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    process::Command,
    time::timeout,
};
use tokio_rustls::TlsConnector;

#[allow(dead_code)]
mod admin_tls;

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;
const LIMIT: u64 = 2048 * 1024 * 1024;
const IO: Duration = Duration::from_secs(15);

struct Fixture {
    directory: tempfile::TempDir,
    namespace: NamespaceName,
    path: EntityPath,
    broker: Broker,
    listener: HttpsListener,
    cert: rcgen::Certificate,
    port: u16,
}

impl Fixture {
    async fn open(path: &str) -> Result<Self> {
        let namespace = NamespaceName::new("tenant")?;
        let path = EntityPath::new(path)?;
        let directory = tempfile::tempdir()?;
        let ledger = TopicLedger::create_fjall_with_limit(
            directory.path(),
            namespace.clone(),
            path.clone(),
            NonZeroU64::new(LIMIT),
        )?;
        let broker = Broker::spawn_finite_topic(ledger, ManualClock::at(1_000))?;
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["127.0.0.1".into()])?;
        let config = Configuration::new(
            cert.pem().as_bytes(),
            key_pair.serialize_pem().as_bytes(),
            JwtPolicy::from_json(&admin_tls::policy().to_string())?,
            namespace.clone(),
            ResourceScope::parse(admin_tls::ROOT)?,
        )?;
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let port = socket.local_addr()?.port();
        let handler =
            FiniteTopicDefinitions::new(namespace.clone(), broker.handle(), classify_admin_error);
        let listener = HttpsListener::with_handler(socket, config, Arc::new(handler));
        Ok(Self {
            directory,
            namespace,
            path,
            broker,
            listener,
            cert,
            port,
        })
    }

    async fn finish(mut self) -> Result<(tempfile::TempDir, TopicLedger)> {
        timeout(IO, self.listener.finish()).await?;
        assert!(self.listener.take_failure().is_none());
        drop(self.broker);
        let ledger = TopicLedger::reopen_fjall(self.directory.path(), self.namespace, self.path)?;
        Ok((self.directory, ledger))
    }
}

fn topic_body(mib: u64, message_kib: u64) -> String {
    format!(
        "<entry xmlns=\"http://www.w3.org/2005/Atom\"><content type=\"application/xml\">\
        <TopicDescription xmlns=\"http://schemas.microsoft.com/netservices/2010/10/servicebus/connect\">\
        <RequiresDuplicateDetection>false</RequiresDuplicateDetection>\
        <MaxSizeInMegabytes>{mib}</MaxSizeInMegabytes>\
        <MaxMessageSizeInKilobytes>{message_kib}</MaxMessageSizeInKilobytes>\
        </TopicDescription></content></entry>"
    )
}

async fn exchange(
    port: u16,
    client: &TlsConnector,
    method: &str,
    target: &str,
    token: &str,
    extra: &str,
    body: &str,
) -> Result<String> {
    timeout(IO, async {
        let socket = TcpStream::connect(("127.0.0.1", port)).await?;
        let mut tls = client.connect(ServerName::try_from("127.0.0.1")?, socket).await?;
        let request = format!(
            "{method} {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n{extra}\r\n{body}",
            body.len()
        );
        tls.write_all(request.as_bytes()).await?;
        let mut reply = Vec::new();
        tls.take(256 * 1024).read_to_end(&mut reply).await?;
        let response = String::from_utf8(reply)?;
        let status = response.split_ascii_whitespace().nth(1).ok_or("missing HTTP status")?;
        println!("SWITCHYARD_FINITE_ATOM_WIRE method={method} path={target} status={status}");
        Ok::<_, Box<dyn Error>>(response)
    }).await?
}

async fn native_usage(
    handle: BrokerHandle,
    namespace: NamespaceName,
    path: &EntityPath,
    expected_limit: Option<u64>,
) -> Result<Option<u64>> {
    let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec!["localhost".into()])?;
    let tls = protocol_amqp::tls_server_config(
        cert.pem().as_bytes(),
        key_pair.serialize_pem().as_bytes(),
    )?;
    let config = AdminTlsConfig::new(
        tls,
        JwtPolicy::from_json(&admin_tls::policy().to_string())?,
        ResourceScope::parse(admin_tls::ROOT)?,
    )?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let address = socket.local_addr()?;
    let mut listener = AdminListenerService::new(socket, config, handle, namespace.clone(), IO);
    let retirement = listener.retirement_handle();
    let calls = async {
        let mut client = admin_tls::client(address, &cert.pem(), "localhost").await?;
        let token = admin_tls::sign(admin_tls::claims("operator"));
        let got = client
            .get_entity(admin_tls::request(
                wire::GetEntityRequest {
                    namespace: namespace.to_string(),
                    path: path.to_string(),
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner();
        assert_eq!(got.kind, wire::EntityKind::Topic as i32);
        assert_eq!(got.path, path.as_str());
        assert_eq!(got.max_size_bytes, expected_limit);
        let listed = client
            .list_entities(admin_tls::request(
                wire::ListEntitiesRequest {
                    namespace: namespace.to_string(),
                    selection: wire::EntitySelection::Topics as i32,
                    page_size: 10,
                    ..Default::default()
                },
                &token,
            ))
            .await?
            .into_inner();
        assert_eq!(listed.entities.as_slice(), std::slice::from_ref(&got));
        println!(
            "SWITCHYARD_FINITE_GRPC path={} limit_bytes={:?} usage_bytes={:?}",
            got.path, got.max_size_bytes, got.used_logical_bytes,
        );
        Ok::<_, Box<dyn Error>>(got.used_logical_bytes)
    };
    let commands = async {
        let result = timeout(IO, calls).await;
        retirement.request();
        result
    };
    let (_, result) = tokio::join!(listener.serve(), commands);
    timeout(IO, listener.finish()).await?;
    assert!(listener.take_failure().is_none());
    result?
}

#[tokio::test]
async fn real_https_finite_mode_and_native_usage_round_trip_without_widening() -> Result {
    let mut fixture = Fixture::open("orders").await?;
    let handle = fixture.broker.handle();
    let mut roots = RootCertStore::empty();
    roots.add(fixture.cert.der().clone())?;
    let client = TlsConnector::from(Arc::new(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ));
    let port = fixture.port;
    let namespace = fixture.namespace.clone();
    let path = fixture.path.clone();
    let retirement = fixture.listener.retirement_handle();
    let exercise = async {
        let operator = admin_tls::sign(admin_tls::claims("operator"));
        let unrelated = admin_tls::sign(admin_tls::claims("entity"));
        let put = "/orders?api-version=2024-05";
        let get = "/orders?api-version=2024-05&enrich=False";
        let shared_list = "/$Resources/Topics?api-version=2024-05&enrich=False&$skip=0&$top=100";
        let list = format!("{shared_list}&definition-only=true");
        let media = "Content-Type: application/atom+xml\r\n";
        let replace = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
        let refused = exchange(
            port,
            &client,
            "PUT",
            put,
            &operator,
            media,
            &topic_body(1024, 96),
        )
        .await?;
        assert!(refused.starts_with("HTTP/1.1 501 "), "{refused}");
        let missing = exchange(port, &client, "GET", get, &operator, "", "").await?;
        assert!(missing.starts_with("HTTP/1.1 404 "), "{missing}");
        let created = exchange(
            port,
            &client,
            "PUT",
            put,
            &operator,
            media,
            &topic_body(2048, 128),
        )
        .await?;
        assert!(
            created.starts_with("HTTP/1.1 201 ")
                && created.contains("<MaxSizeInMegabytes>2048</MaxSizeInMegabytes>"),
            "{created}"
        );
        let forbidden = exchange(port, &client, "GET", &list, &unrelated, "", "").await?;
        assert!(forbidden.starts_with("HTTP/1.1 403 "), "{forbidden}");
        let refused = exchange(
            port,
            &client,
            "PUT",
            put,
            &operator,
            replace,
            &topic_body(1024, 64),
        )
        .await?;
        assert!(refused.starts_with("HTTP/1.1 501 "), "{refused}");
        let unchanged = exchange(port, &client, "GET", get, &operator, "", "").await?;
        assert!(
            unchanged.contains("<MaxMessageSizeInKilobytes>128</MaxMessageSizeInKilobytes>"),
            "{unchanged}"
        );
        let updated = exchange(
            port,
            &client,
            "PUT",
            put,
            &operator,
            replace,
            &topic_body(2048, 64),
        )
        .await?;
        assert!(
            updated.starts_with("HTTP/1.1 200 ")
                && updated.contains("<MaxMessageSizeInKilobytes>64</MaxMessageSizeInKilobytes>"),
            "{updated}"
        );
        let listed = exchange(port, &client, "GET", &list, &operator, "", "").await?;
        assert!(
            listed.starts_with("HTTP/1.1 200 ")
                && listed.contains("<MaxSizeInMegabytes>2048</MaxSizeInMegabytes>"),
            "{listed}"
        );
        let runtime = exchange(
            port,
            &client,
            "GET",
            "/orders?api-version=2024-05&enrich=True",
            &operator,
            "",
            "",
        )
        .await?;
        assert!(runtime.starts_with("HTTP/1.1 400 "), "{runtime}");
        let deleted = exchange(port, &client, "DELETE", put, &operator, "", "").await?;
        assert!(deleted.starts_with("HTTP/1.1 501 "), "{deleted}");
        let marked_singleton = format!("{get}&definition-only=true");
        let misplaced =
            exchange(port, &client, "GET", &marked_singleton, &operator, "", "").await?;
        assert!(misplaced.starts_with("HTTP/1.1 400 "), "{misplaced}");
        assert_eq!(
            native_usage(handle.clone(), namespace.clone(), &path, Some(LIMIT)).await?,
            Some(0)
        );

        handle
            .submit(
                namespace.clone(),
                path.clone(),
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new("one")?,
                    config: SubscriptionConfig::default(),
                },
            )
            .await?;
        assert!(matches!(
            handle
                .submit(
                    namespace.clone(),
                    path.clone(),
                    CommandKind::Send {
                        message_id: "retained".into(),
                        body: vec![42; 33],
                        time_to_live_millis: None,
                        session_id: None,
                        scheduled_enqueue_at: None,
                        envelope: None,
                    }
                )
                .await?,
            CommandOutcome::Published { .. },
        ));
        let ambiguous = exchange(port, &client, "GET", shared_list, &operator, "", "").await?;
        assert!(
            ambiguous.starts_with("HTTP/1.1 400 ")
                && ambiguous.contains("runtime profile unavailable")
                && !ambiguous.contains("<feed"),
            "{ambiguous}"
        );
        let unpaged = exchange(
            port,
            &client,
            "GET",
            "/$Resources/Topics?api-version=2024-05&enrich=False",
            &operator,
            "",
            "",
        )
        .await?;
        assert!(
            unpaged.starts_with("HTTP/1.1 400 ") && unpaged.contains("runtime profile unavailable"),
            "{unpaged}"
        );
        let used = native_usage(handle.clone(), namespace.clone(), &path, Some(LIMIT))
            .await?
            .filter(|used| *used > 0)
            .expect("nonempty topic logical usage");
        Ok::<_, Box<dyn Error>>(used)
    };
    let commands = async {
        let result = exercise.await;
        retirement.request();
        result
    };
    let (_, used) = tokio::join!(fixture.listener.serve(), commands);
    let (_directory, ledger) = fixture.finish().await?;
    let raw_actual = ledger
        .snapshot()?
        .entries()
        .iter()
        .filter(|(key, _)| matches!(key.first(), Some(0x03..=0x07 | 0x09 | 0x0B)))
        .map(|(key, value)| (key.len() + value.len()) as u64)
        .sum::<u64>();
    assert_eq!(used?, raw_actual);
    assert_eq!(ledger.max_size_bytes().map(NonZeroU64::get), Some(LIMIT));
    println!("SWITCHYARD_FINITE_RAW quota_bytes={LIMIT} usage_bytes={raw_actual} display_mib=2048");
    Ok(())
}

#[tokio::test]
#[ignore = "requires the two approved pinned .NET builds and custody arguments"]
async fn pinned_clients_round_trip_finite_mode_on_real_https() -> Result {
    let args: Vec<Vec<String>> =
        serde_json::from_str(&std::env::var("SWITCHYARD_ATOM_FINITE_TOPIC_SDK_ARGS")?)?;
    assert_eq!(args.len(), 2);
    for (entry, selector) in args.into_iter().zip(["declared-current", "previous"]) {
        assert_eq!(entry.len(), 6);
        assert!(std::path::Path::new(&entry[0]).is_absolute() && entry[1] == selector);
        let mut fixture = Fixture::open(&format!("finite-topic-{selector}")).await?;
        let retirement = fixture.listener.retirement_handle();
        let pin = format!("{:x}", Sha256::digest(fixture.cert.der()));
        let random = ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new()).unwrap();
        let nonce: String = random
            .expose()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let mut command = Command::new("dotnet");
        command
            .args(&entry)
            .arg("finite-topic-definitions")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .env("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false")
            .env("SWITCHYARD_SDK_NONCE", nonce)
            .env(
                "SWITCHYARD_ATOM_QUEUE_ENDPOINT",
                format!("https://127.0.0.1:{}", fixture.port),
            )
            .env("SWITCHYARD_ATOM_QUEUE_LEAF_SHA256", pin)
            .env(
                "SWITCHYARD_ATOM_QUEUE_TOKEN",
                admin_tls::sign(admin_tls::claims("operator")),
            )
            .env_remove("SWITCHYARD_SDK_DIAGNOSTICS");
        let exercise = async {
            let status = timeout(Duration::from_secs(45), command.status()).await;
            retirement.request();
            status
        };
        let (_, status) = tokio::join!(fixture.listener.serve(), exercise);
        assert!(status??.success(), "pinned finite SDK failed: {selector}");
        let (_directory, ledger) = fixture.finish().await?;
        let Some(domain::AdminCatalogEntry::FiniteTopic {
            topic,
            max_size_bytes,
            used_logical_bytes,
        }) = ledger.admin_topic()?
        else {
            panic!("finite definition was not persisted")
        };
        assert_eq!(max_size_bytes, LIMIT);
        assert_eq!(used_logical_bytes, 0);
        assert_eq!(topic.config.max_message_bytes, 64 * 1024);
        assert_eq!(topic.config.default_time_to_live_millis, Some(20_000));
    }
    Ok(())
}

#[tokio::test]
async fn default_owner_refuses_the_explicit_finite_write_path() -> Result {
    use admin_api::{
        ServiceError, UnsupportedFeature,
        atom::topic::{FiniteTopicBackend, FiniteTopicWrite, TopicWrite},
    };
    let store = storage::MemoryStore::default();
    let machine = domain::StateMachine::new(store.clone());
    let broker = Broker::spawn(server::LocalProposer::new(machine, ManualClock::at(1_000)));
    let namespace = NamespaceName::new("tenant")?;
    let path = EntityPath::new("orders")?;
    assert!(matches!(
        broker
            .handle()
            .write_finite_topic(
                namespace.clone(),
                path.clone(),
                FiniteTopicWrite {
                    write: TopicWrite::Create(TopicConfig::default()),
                    max_size_bytes: LIMIT,
                }
            )
            .await,
        Err(ServiceError::Unsupported(UnsupportedFeature::Capacity)),
    ));
    use storage::StateStore;
    assert!(store.snapshot()?.entries().is_empty());
    println!("SWITCHYARD_FINITE_DEFAULT write=refused snapshot_rows=0");
    assert_eq!(
        broker
            .handle()
            .submit(
                namespace.clone(),
                path.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default()
                }
            )
            .await?,
        CommandOutcome::TopicCreated,
    );
    assert_eq!(
        native_usage(broker.handle(), namespace, &path, None).await?,
        None
    );
    Ok(())
}
