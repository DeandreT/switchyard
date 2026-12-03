use std::{process::Stdio, sync::Arc, time::Duration};

use admin_api::atom::{
    https::{Configuration, HttpsListener},
    queue::QueueDefinitions,
};
use auth::{JwtPolicy, ResourceScope};
use domain::{EntityPath, NamespaceName, StateMachine};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use server::{Broker, LocalProposer, ManualClock, classify_admin_error};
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

const IO_LIMIT: Duration = Duration::from_secs(15);
const BODY: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>",
    "<RequiresDuplicateDetection>false</RequiresDuplicateDetection>",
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
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let namespace = NamespaceName::new("tenant").unwrap();
        let cfg = Configuration::new(
            cert.pem().as_bytes(),
            key_pair.serialize_pem().as_bytes(),
            JwtPolicy::from_json(&admin_tls::policy().to_string()).unwrap(),
            namespace.clone(),
            ResourceScope::parse(admin_tls::ROOT).unwrap(),
        )
        .unwrap();
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = socket.local_addr().unwrap().port();
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(store),
            ManualClock::at(1),
        ));
        let handler = QueueDefinitions::new(namespace, broker.handle(), classify_admin_error);
        let listener = HttpsListener::with_handler(socket, cfg, Arc::new(handler));
        Self {
            listener,
            broker,
            port,
            cert,
        }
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
    let mut roots = RootCertStore::empty();
    roots.add(fixture.cert.der().clone()).unwrap();
    let client = TlsConnector::from(Arc::new(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ));
    let port = fixture.port;
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let put = "/orders?api-version=2024-05";
        let get = "/orders?api-version=2024-05&enrich=False";
        let media = "Content-Type: application/atom+xml\r\n";
        let reply = exchange(&client, port, "PUT", put, "sender", media, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 403 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), before);
        let reply = exchange(&client, port, "PUT", put, "entity", media, BODY).await;
        assert!(reply.starts_with("HTTP/1.1 201 "), "{reply}");
        let reply = exchange(&client, port, "GET", get, "entity", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ")
                && reply.contains("<MaxDeliveryCount>14</MaxDeliveryCount>"),
            "{reply}"
        );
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
        let conditional = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
        let invalid = BODY.replace(
            "</QueueDescription>",
            "<ForwardTo>other</ForwardTo></QueueDescription>",
        );
        let reply = exchange(&client, port, "PUT", put, "entity", conditional, &invalid).await;
        assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), active);
        let change = BODY.replace(">14<", ">17<");
        let reply = exchange(&client, port, "PUT", put, "entity", conditional, &change).await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ")
                && reply.contains("<MaxDeliveryCount>17</MaxDeliveryCount>"),
            "{reply}"
        );
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);
    assert_eq!(
        StateMachine::new(provider.open().unwrap())
            .admin_queue(
                &NamespaceName::new("tenant").unwrap(),
                &EntityPath::new("orders").unwrap()
            )
            .unwrap()
            .unwrap()
            .config
            .max_delivery_count,
        17,
    );
}

#[tokio::test]
async fn real_https_queue_definitions_on_memory_and_reopened_fjall() {
    ordinary_queue(MemoryProvider::new()).await;
    ordinary_queue(DurableProvider::temporary().unwrap().preserving_failures()).await;
}

#[tokio::test]
#[ignore = "requires the two approved .NET pin builds and custody arguments"]
async fn pinned_clients_create_get_and_update_on_real_loopback_https() {
    let raw = std::env::var("SWITCHYARD_ATOM_QUEUE_SDK_ARGS").unwrap();
    let args: Vec<Vec<String>> = serde_json::from_str(&raw).unwrap();
    assert_eq!(args.len(), 2);
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let mut fixture = Fixture::open(provider.open().unwrap()).await;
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
                .arg("queue-definitions")
                .stdin(Stdio::null())
                .kill_on_drop(true)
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
