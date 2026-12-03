use std::num::NonZeroU64;

use domain::{
    Command, CommandKind, CommandOutcome, EntityPath, MessageContent, QueueCapacity, QueueConfig,
    RawMessage, Timestamp, TopicConfig, keys, topic_accounting::TopicLedger,
};
use server::ManualClock;
use storage::{FjallStore, StateStore};
use tonic::{Code, transport::Channel};
use wire::entity_service_client::EntityServiceClient;

use super::*;

const NAMESPACE: &str = "tenant";
const TOPIC: &str = "fixed-topic";
const LIMIT: u64 = 2 * 1024 * 1024 + 37;
const NOW: u64 = 1_000;
const DUE: u64 = 10_000;

struct Listener {
    cli: Files,
    grpc: EntityServiceClient<Channel>,
    retirement: AdminRetirement,
    task: JoinHandle<AdminListenerService>,
}

impl Listener {
    async fn start(broker: &Broker) -> Result<Self> {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".into()])?;
        let config = AdminTlsConfig::new(
            protocol_amqp::tls_server_config(
                cert.pem().as_bytes(),
                key_pair.serialize_pem().as_bytes(),
            )?,
            JwtPolicy::from_json(&policy().to_string())?,
            ResourceScope::parse(ROOT)?,
        )?;
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let address = socket.local_addr()?;
        let cli = Files::new(&cert.pem(), address.port(), NAMESPACE)?;
        let mut admin = AdminListenerService::new(
            socket,
            config,
            broker.handle(),
            NamespaceName::new(NAMESPACE)?,
            WAIT,
        );
        let retirement = admin.retirement_handle();
        let task = tokio::spawn(async move {
            admin.serve().await;
            admin
        });
        let grpc = jwt_fixture::client(address, &cert.pem(), "localhost").await?;
        Ok(Self {
            cli,
            grpc,
            retirement,
            task,
        })
    }

    fn request<T>(&self, body: T) -> Request<T> {
        jwt_fixture::request(body, &self.cli.credential)
    }

    async fn get(&mut self, path: &str) -> Result<wire::Entity> {
        let request = self.request(get(NAMESPACE, path));
        Ok(self.grpc.get_entity(request).await?.into_inner())
    }

    async fn list(&mut self, selection: wire::EntitySelection) -> Result<Vec<wire::Entity>> {
        let request = self.request(wire::ListEntitiesRequest {
            namespace: NAMESPACE.into(),
            selection: selection.into(),
            page_size: 10,
            ..Default::default()
        });
        let page = self.grpc.list_entities(request).await?.into_inner();
        assert_eq!(page.continuation, None);
        Ok(page.entities)
    }

    async fn finish(self) -> Result {
        self.retirement.request();
        let mut admin = tokio::time::timeout(WAIT, self.task).await??;
        tokio::time::timeout(WAIT, admin.finish()).await?;
        assert!(admin.take_failure().is_none());
        Ok(())
    }
}

fn get(namespace: &str, path: &str) -> wire::GetEntityRequest {
    wire::GetEntityRequest {
        namespace: namespace.into(),
        path: path.into(),
        ..Default::default()
    }
}

fn assert_capacity_json(entity: &Value, limit: Option<u64>, used: Option<u64>) {
    for (field, exact) in [("max_size_bytes", limit), ("used_logical_bytes", used)] {
        let value = entity
            .get(field)
            .expect("capacity field missing from CLI JSON");
        match exact {
            Some(bytes) => assert_eq!(value.as_u64(), Some(bytes), "{field}: {value}"),
            None => assert!(value.is_null(), "{field}: {value}"),
        }
    }
}

async fn refuse_capacity_options(
    listener: &mut Listener,
    kind: wire::EntityKind,
    existing: &str,
) -> Result {
    // An existing name cannot rewrite its limit via Create, even if it
    // repeats the configured number. A new name cannot select a finite owner.
    for (path, limit, used) in [
        (existing, Some(0), None),
        (existing, Some(LIMIT), None),
        (existing, Some(LIMIT + 1), None),
        (existing, None, Some(0)),
        (existing, None, Some(77)),
        ("unprovisioned", Some(LIMIT), None),
    ] {
        let request = listener.request(wire::CreateEntityRequest {
            namespace: NAMESPACE.into(),
            path: path.into(),
            kind: kind.into(),
            max_size_bytes: limit,
            used_logical_bytes: used,
            ..Default::default()
        });
        assert_eq!(
            listener
                .grpc
                .create_entity(request)
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
    }
    let request = listener.request(get("another-tenant", existing));
    assert_eq!(
        listener.grpc.get_entity(request).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let request = listener.request(wire::ListEntitiesRequest {
        namespace: "another-tenant".into(),
        selection: wire::EntitySelection::Topics.into(),
        page_size: 10,
        ..Default::default()
    });
    assert_eq!(
        listener
            .grpc
            .list_entities(request)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let request = listener.request(wire::CreateEntityRequest {
        namespace: NAMESPACE.into(),
        subscription_topic: Some(existing.into()),
        subscription_name: Some("wrong-kind".into()),
        kind: kind.into(),
        max_size_bytes: Some(0),
        ..Default::default()
    });
    assert_eq!(
        listener
            .grpc
            .create_entity(request)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        listener
            .grpc
            .get_entity(Request::new(get(NAMESPACE, existing)))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_native_capacity_absence_includes_historical_finite_queue_metadata() -> Result {
    let directory = tempfile::tempdir()?;
    let namespace = NamespaceName::new(NAMESPACE)?;
    let store = FjallStore::open(directory.path())?;
    let machine = StateMachine::new(store.clone());
    for (path, config) in [
        ("ordinary", QueueConfig::default()),
        (
            "recorded-limit",
            QueueConfig {
                capacity: QueueCapacity::Finite {
                    max_size_bytes: domain::QUEUE_CAPACITY_GRANULARITY_BYTES,
                },
                ..QueueConfig::default()
            },
        ),
    ] {
        assert_eq!(
            machine.apply(&Command::new(
                namespace.clone(),
                EntityPath::new(path)?,
                Timestamp::from_millis(NOW),
                CommandKind::CreateQueue { config },
            ))?,
            CommandOutcome::QueueCreated
        );
    }
    let before = store.snapshot()?;
    let broker = Broker::spawn(LocalProposer::new(machine, ManualClock::at(NOW)));
    let mut listener = Listener::start(&broker).await?;
    let list = listener.list(wire::EntitySelection::Queues).await?;
    let cli_list = listener
        .cli
        .ok(&["queue", "list", "--page-size", "1"])
        .await?;
    let cli_list = cli_list["entities"].as_array().unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(cli_list.len(), 2);
    for path in ["ordinary", "recorded-limit"] {
        let entity = listener.get(path).await?;
        assert_eq!(entity.kind, wire::EntityKind::Queue as i32);
        assert_eq!(
            (entity.max_size_bytes, entity.used_logical_bytes),
            (None, None)
        );
        assert!(list.contains(&entity));
        let cli_entity = listener.cli.ok(&["queue", "get", path]).await?;
        assert_capacity_json(&cli_entity, None, None);
        assert!(cli_list.contains(&cli_entity));
    }
    refuse_capacity_options(&mut listener, wire::EntityKind::Queue, "recorded-limit").await?;
    listener
        .cli
        .fail(&["topic", "get", "recorded-limit"], "different kind")
        .await?;
    listener
        .cli
        .fail(
            &["queue", "create", "unprovisioned", "--max-size-bytes", "0"],
            "unexpected argument",
        )
        .await?;
    listener.finish().await?;
    drop(broker);
    drop(store);
    assert_eq!(FjallStore::open(directory.path())?.snapshot()?, before);
    Ok(())
}

async fn assert_finite_view(listener: &mut Listener, exact_usage: u64) -> Result {
    let native = listener.get(TOPIC).await?;
    assert_eq!(native.kind, wire::EntityKind::Topic as i32);
    assert_eq!(native.path, TOPIC);
    assert_eq!(native.max_size_bytes, Some(LIMIT));
    assert_eq!(native.used_logical_bytes, Some(exact_usage));
    assert_eq!(
        listener.list(wire::EntitySelection::Topics).await?,
        [native]
    );
    let cli = listener.cli.ok(&["topic", "get", TOPIC]).await?;
    assert_capacity_json(&cli, Some(LIMIT), Some(exact_usage));
    let page = listener
        .cli
        .ok(&["topic", "list", "--page-size", "1"])
        .await?;
    assert_eq!(page["entities"].as_array().unwrap().as_slice(), &[cli]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_finite_topic_native_capacity_reports_zero_and_exact_retained_bytes() -> Result {
    let namespace = NamespaceName::new(NAMESPACE)?;
    let path = EntityPath::new(TOPIC)?;
    let directory = tempfile::tempdir()?;
    let ledger = TopicLedger::create_fjall_with_limit(
        directory.path(),
        namespace.clone(),
        path.clone(),
        NonZeroU64::new(LIMIT),
    )?;
    let reopen = || TopicLedger::reopen_fjall(directory.path(), namespace.clone(), path.clone());
    let broker = Broker::spawn_finite_topic(ledger, ManualClock::at(NOW))?;
    let handle = broker.handle();
    assert_eq!(
        handle
            .submit(
                namespace.clone(),
                path.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default()
                },
            )
            .await?,
        CommandOutcome::TopicCreated
    );
    let mut listener = Listener::start(&broker).await?;
    assert_finite_view(&mut listener, 0).await?;
    let binding = handle.bind_entity(namespace.clone(), path.clone()).await?;
    let due = Timestamp::from_millis(DUE);
    let outcome = handle
        .submit_bound(
            binding,
            CommandKind::SendContent {
                content: MessageContent::Raw(RawMessage {
                    message_id: "scheduled-retained".into(),
                    body: vec![42; 73],
                    scheduled_enqueue_at: Some(due),
                    ..RawMessage::default()
                }),
            },
        )
        .await?;
    let CommandOutcome::Published { sequences, .. } = outcome else {
        panic!("expected the scheduled publication: {outcome:?}");
    };
    let [placeholder] = sequences.as_slice() else {
        panic!("expected one scheduled placeholder");
    };
    listener.finish().await?;
    drop(broker);

    let ledger = reopen()?;
    let before = ledger.snapshot()?;
    // There is exactly one payload and one schedule marker. Count those
    // stored key/value bytes independently of the native response.
    let charged = [
        keys::message(&namespace, &path, *placeholder),
        keys::scheduled(&namespace, &path, due, *placeholder),
    ];
    let mut exact_usage = 0;
    for key in &charged {
        let (_, value) = before
            .entries()
            .iter()
            .find(|(stored, _)| stored == key)
            .unwrap();
        exact_usage += u64::try_from(key.len() + value.len())?;
    }
    assert_eq!(ledger.usage()?.bytes(), exact_usage);
    assert!(exact_usage > 73 && exact_usage < LIMIT);

    let broker = Broker::spawn_finite_topic(ledger, ManualClock::at(NOW))?;
    let mut listener = Listener::start(&broker).await?;
    assert_finite_view(&mut listener, exact_usage).await?;
    refuse_capacity_options(&mut listener, wire::EntityKind::Topic, TOPIC).await?;
    let request = listener.request(wire::ListEntitiesRequest {
        namespace: NAMESPACE.into(),
        selection: wire::EntitySelection::Queues.into(),
        page_size: 10,
        ..Default::default()
    });
    assert_eq!(
        listener
            .grpc
            .list_entities(request)
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    listener
        .cli
        .fail(&["queue", "get", TOPIC], "different kind")
        .await?;
    listener.cli.fail(&["queue", "list"], "unsupported").await?;
    listener
        .cli
        .fail(&["topic", "create", TOPIC], "unsupported")
        .await?;
    assert_finite_view(&mut listener, exact_usage).await?;
    listener.finish().await?;
    drop(broker);

    let ledger = reopen()?;
    assert_eq!(ledger.snapshot()?, before);
    assert_eq!(ledger.max_size_bytes(), NonZeroU64::new(LIMIT));
    assert_eq!(ledger.usage()?.bytes(), exact_usage);
    println!(
        "native capacity: configured={LIMIT} bytes, empty=0 bytes, retained={exact_usage} bytes"
    );
    Ok(())
}
