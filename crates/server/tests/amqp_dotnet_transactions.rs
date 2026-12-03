//! Pinned SDK TCP transaction gates. The ordinary workspace suite ignores them.

use std::{error::Error, path::Path, time::Duration};

#[allow(dead_code)]
mod sdk_child;

use amqp::{Body, MessageId, Symbol, Value, decode_stored_message};
use auth::{PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule};
use domain::{CommandKind, EntityPath, NamespaceName, QueueConfig, SequenceNumber, StateMachine};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use sdk_child::{
    SdkRun,
    matrix::{self, Backend},
    pins::SdkPin,
};
use server::{Broker, LocalProposer, SystemClock};
use storage::{FjallStore, MemoryStore, StateStore};
use tokio::net::TcpListener;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const HOST: &str = "tenant.servicebus.windows.net";
const RULE: &str = "queue-transaction-fixture";
const KEY: &str = "local-test-key";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, dotnet 10 and a pinned NuGet restore"]
async fn declared_current_memory_tcp_transactions() -> TestResult {
    run(SdkPin::DeclaredCurrent, Backend::Memory).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, dotnet 10 and a pinned NuGet restore"]
async fn previous_memory_tcp_transactions() -> TestResult {
    run(SdkPin::Previous, Backend::Memory).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, dotnet 10 and a pinned NuGet restore"]
async fn declared_current_fjall_tcp_transactions() -> TestResult {
    run(SdkPin::DeclaredCurrent, Backend::Fjall).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, dotnet 10 and a pinned NuGet restore"]
async fn previous_fjall_tcp_transactions() -> TestResult {
    run(SdkPin::Previous, Backend::Fjall).await
}

async fn run(pin: SdkPin, backend: Backend) -> TestResult {
    println!(
        "SDK_TRANSACTION_CELL pin={} backend={} transport=tcp",
        pin.selector(),
        backend.name(),
    );
    match backend {
        Backend::Memory => run_store(pin, MemoryStore::default(), None).await,
        Backend::Fjall => {
            let directory = tempfile::tempdir()?;
            run_store(
                pin,
                FjallStore::open(directory.path())?,
                Some(directory.path()),
            )
            .await
        }
    }
}

async fn run_store<S: StateStore>(pin: SdkPin, store: S, directory: Option<&Path>) -> TestResult {
    let namespace = NamespaceName::new("tenant")?;
    let orders = EntityPath::new("orders")?;
    let other = EntityPath::new("other")?;
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(store.clone()),
        SystemClock,
    ));
    for queue in [&orders, &other] {
        broker.handle().submit_blocking(
            namespace.clone(),
            queue.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
    }
    broker.handle().submit_blocking(
        namespace.clone(),
        orders.clone(),
        CommandKind::Send {
            message_id: "settlement-seed".into(),
            body: b"settlement-seed".to_vec(),
            time_to_live_millis: None,
            scheduled_enqueue_at: None,
            session_id: None,
            envelope: None,
        },
    )?;

    let rule = SharedAccessRule::new(
        RULE,
        ResourceScope::namespace(HOST)?,
        SharedAccessKey::new(KEY)?,
        None,
        PermissionSet::SEND | PermissionSet::LISTEN,
    )?;
    let authentication =
        protocol_amqp::SharedAccessAuthentication::new(SharedAccessPolicy::new([rule])?, HOST)?
            .with_authorization_timeout(Duration::from_secs(20));
    let CertifiedKey { cert, key_pair } =
        generate_simple_self_signed(vec![String::from("localhost")])?;
    let tls = protocol_amqp::tls_server_config(
        cert.pem().as_bytes(),
        key_pair.serialize_pem().as_bytes(),
    )?;
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let port = socket.local_addr()?.port();
    let mut service = protocol_amqp::AmqpListener::new(broker.handle(), namespace.clone())
        .with_tls(tls)
        .with_shared_access_authentication(authentication)
        .with_local_queue_transactions()
        .into_tcp_service(socket);
    let timer = matrix::Timer::start(broker.handle())?;
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../conformance/dotnet-current");
    let output = matrix::serve(&mut service, async {
        let mut run = SdkRun::prepare(&source, "Switchyard.Conformance.DotNetCurrent.csproj", pin)?;
        run.build().await?;
        run.run(
            &[
                "--queue-transactions".into(),
                HOST.into(),
                format!("sb://localhost:{port}").into(),
                "orders".into(),
                RULE.into(),
                KEY.into(),
            ],
            &[],
        )
        .await
    })
    .await;
    let quiesced = matrix::quiesce(service, timer).await;
    let state = verify_store(&store, &namespace, &orders, &other);
    let finished = matrix::finish(broker, store, directory).await;
    quiesced?;
    finished?;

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
    if !stdout.lines().any(|line| line == "SDK_QUEUE_TRANSACTIONS_VERIFIED commit=2-sends+complete rollback=1-send refused=cross-primary,batch-envelope") {
        return Err("pinned SDK did not report all expected transaction results".into());
    }
    state
}

fn verify_store<S: StateStore>(
    store: &S,
    namespace: &NamespaceName,
    orders: &EntityPath,
    other: &EntityPath,
) -> TestResult {
    let machine = StateMachine::new(store.clone());
    let ready = machine.ready_sequences(namespace, orders, 8)?;
    if ready != [SequenceNumber::new(2), SequenceNumber::new(3)]
        || machine
            .message(namespace, orders, SequenceNumber::new(1))?
            .is_some()
        || machine
            .message(namespace, orders, SequenceNumber::new(4))?
            .is_some()
        || machine
            .message(namespace, other, SequenceNumber::new(1))?
            .is_some()
    {
        return Err(
            format!("unexpected SDK transaction postcondition: ready orders {ready:?}").into(),
        );
    }
    for queue in [orders, other] {
        if !machine
            .dead_lettered_sequences(namespace, queue, 1)?
            .is_empty()
            || !machine.scheduled_sequences(namespace, queue, 1)?.is_empty()
        {
            return Err(format!("unexpected dead-lettered or scheduled message on {queue}").into());
        }
    }
    for (sequence, id) in [(2, "commit-a"), (3, "commit-b")] {
        let original = machine
            .message(namespace, orders, SequenceNumber::new(sequence))?
            .ok_or("committed message missing")?;
        let envelope = original.envelope.ok_or("missing original AMQP envelope")?;
        let raw = decode_stored_message(envelope.as_bytes())?;
        let header = raw.header.ok_or("SDK AMQP header lost")?;
        let properties = raw.properties.ok_or("SDK AMQP properties lost")?;
        if original.message_id != id
            || !envelope.overlay().is_empty()
            || raw.body != Body::Data(vec![vec![0, 255, 83, 87].into()])
            || !header.durable
            || header.priority != 7
            || properties.message_id != Some(MessageId::from(id))
            || properties.correlation_id != Some(MessageId::from(format!("correlation-{id}")))
            || properties.subject.as_deref() != Some("orders.transaction")
            || properties.content_type != Some(Symbol::from("application/octet-stream"))
            || properties.content_encoding != Some(Symbol::from("binary"))
            || properties.user_id.as_ref().map(amqp::Binary::as_slice) != Some(&[1, 0, 255])
        {
            return Err(format!("changed body, AMQP header, or properties on {id}").into());
        }
        let application = raw
            .application_properties
            .ok_or("SDK application properties lost")?;
        let phase = Value::String(id.to_owned());
        if application.get("phase") != Some(&phase)
            || application.get("attempt") != Some(&Value::Int(7))
            || raw.delivery_annotations.as_ref().and_then(|annotations| {
                annotations.get(&"x-switchyard-transaction-delivery".into())
            }) != Some(&phase)
            || raw
                .message_annotations
                .as_ref()
                .and_then(|annotations| annotations.get(&"x-switchyard-transaction-message".into()))
                != Some(&phase)
            || raw
                .footer
                .as_ref()
                .and_then(|footer| footer.get(&"x-switchyard-transaction-footer".into()))
                != Some(&phase)
        {
            return Err(
                format!("changed application properties, annotations, or footer on {id}").into(),
            );
        }
    }
    println!(
        "SDK_TRANSACTION_NATIVE_VERIFIED exact ready sequences, original AMQP envelopes, completed seed, empty rollback targets"
    );
    Ok(())
}
