use admin_api::atom::{
    https::Refusal,
    queue_delete::{QueueDelete, QueueDeleteBackend},
};
use domain::{EntityBinding, EntityBindingKind, MessageInput};
use server::{BrokerHandle, Clock, RetirementStart, RetirementStatus};
use std::sync::atomic::{AtomicU8, Ordering};
use tokio::sync::Notify;

use super::*;

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

async fn delete_fixture(broker: Broker, backend: impl QueueDeleteBackend) -> Fixture {
    let ns = namespace();
    let definitions =
        SubscriptionDefinitions::new(ns.clone(), broker.handle(), classify_admin_error);
    Fixture::with_handler(broker, QueueDelete::new(ns, definitions, backend)).await
}

fn spawning_owner<S: StateStore>(store: S) -> Broker {
    Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store), ManualClock::at(1_000)),
        namespace(),
    )
}

#[derive(Clone, Default)]
pub(super) struct HideOnlyClock(Arc<AtomicU8>);

impl HideOnlyClock {
    pub(super) fn allow_hide_only(&self) {
        self.0.store(1, Ordering::SeqCst);
    }
}

impl Clock for HideOnlyClock {
    fn now(&self) -> domain::Timestamp {
        // Permit the hide to stamp, then hold cleanup behind the clock floor
        // until the store reopens with a healthy clock.
        let phase = self
            .0
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |phase| {
                (phase == 1).then_some(2)
            })
            .unwrap_or_else(|phase| phase);
        domain::Timestamp::from_millis(if phase == 2 { 0 } else { 1_000 })
    }
}

async fn setup_queue(handle: &BrokerHandle, path: &EntityPath, count: usize) -> EntityBinding {
    assert_eq!(
        handle
            .submit(
                namespace(),
                path.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await
            .unwrap(),
        CommandOutcome::QueueCreated,
    );
    if count > 0 {
        assert!(matches!(
            handle
                .submit(
                    namespace(),
                    path.clone(),
                    CommandKind::SendBatch {
                        messages: (0..count)
                            .map(|index| MessageInput {
                                message_id: format!("message-{index}"),
                                body: vec![42],
                                ..Default::default()
                            })
                            .collect(),
                    },
                )
                .await
                .unwrap(),
            CommandOutcome::BatchSent { stored, .. } if stored as usize == count
        ));
    }
    handle.bind_entity(namespace(), path.clone()).await.unwrap()
}

#[tokio::test]
async fn queue_delete_wire_scope_and_hide_survive_fjall_reopen() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let ns = namespace();
    let clock = HideOnlyClock::default();
    let owner = Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store.clone()), clock.clone()),
        ns.clone(),
    );
    let handle = owner.handle();
    let path = EntityPath::new("orders").unwrap();
    let binding = setup_queue(&handle, &path, 96).await;
    let topic = EntityPath::new("topic").unwrap();
    handle
        .submit(
            ns.clone(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: Default::default(),
            },
        )
        .await
        .unwrap();
    let fixture = delete_fixture(owner, handle).await;
    let client = fixture.client();
    let port = fixture.port;
    let Fixture {
        mut listener,
        broker,
        ..
    } = fixture;
    let retirement = listener.retirement_handle();
    let calls = async {
        let path = "/orders?api-version=2024-05";
        let before = store.snapshot().unwrap();
        let topic_definition = exchange(
            &client,
            port,
            "GET",
            "/topic?api-version=2024-05&enrich=False",
            "operator",
            "",
            "",
        )
        .await;
        assert!(
            topic_definition.starts_with("HTTP/1.1 200 ")
                && topic_definition.contains("<TopicDescription "),
            "{topic_definition}"
        );
        for (target, who, headers, body, status) in [
            (path, "sender", "", "", 403),
            (path, "foreign", "", "", 403),
            ("/missing?api-version=2024-05", "entity", "", "", 403),
            ("/missing?api-version=2024-05", "operator", "", "", 404),
            ("/topic?api-version=2024-05", "operator", "", "", 404),
            (
                "/topic/subscriptions/child?api-version=2024-05",
                "operator",
                "",
                "",
                400,
            ),
            (
                "/orders/$DeadLetterQueue?api-version=2024-05",
                "operator",
                "",
                "",
                400,
            ),
            (
                "/orders?api-version=2024-05&enrich=False",
                "entity",
                "",
                "",
                400,
            ),
            (path, "entity", "If-Match: *\r\n", "", 400),
            (path, "entity", "If-Unmodified-Since: invalid\r\n", "", 400),
            (
                path,
                "entity",
                "ServiceBusDlqSupplementaryAuthorization: fixture\r\n",
                "",
                400,
            ),
            (
                path,
                "entity",
                "ServiceBusSupplementaryAuthorization: fixture\r\n",
                "",
                400,
            ),
            (path, "entity", "", "unexpected content", 415),
        ] {
            let reply = exchange(&client, port, "DELETE", target, who, headers, body).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
        }
        assert_eq!(store.snapshot().unwrap(), before);
        clock.allow_hide_only();
        let reply = exchange(&client, port, "DELETE", path, "entity", "", "").await;
        let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 "), "{reply}");
        assert!(body.is_empty(), "{reply}");
        let reply = exchange(
            &client,
            port,
            "GET",
            "/orders?api-version=2024-05&enrich=False",
            "entity",
            "",
            "",
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 404 "), "{reply}");
        let reply = exchange(&client, port, "DELETE", path, "entity", "", "").await;
        assert!(reply.starts_with("HTTP/1.1 404 "), "{reply}");
        drop(broker);
        let stopped = store.snapshot().unwrap();
        let reply = exchange(&client, port, "DELETE", path, "entity", "", "").await;
        assert!(reply.starts_with("HTTP/1.1 503 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), stopped);
        retirement.request();
    };
    tokio::join!(listener.serve(), calls);
    tokio::time::timeout(IO_LIMIT, listener.finish())
        .await
        .unwrap();
    assert!(listener.take_failure().is_none());
    drop(store);

    let store = provider.open().unwrap();
    let machine = StateMachine::new(store.clone());
    assert!(machine.admin_queue(&ns, &path).unwrap().is_none());
    assert!(machine.admin_topic(&ns, &topic).unwrap().is_some());
    assert!(!machine.retirement_complete(&binding).unwrap());
    assert_eq!(machine.ready_sequences(&ns, &path, 100).unwrap().len(), 96);
    let broker = spawning_owner(store);
    tokio::time::timeout(IO_LIMIT, async {
        while !machine.retirement_complete(&binding).unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let fresh = setup_queue(&broker.handle(), &path, 1).await;
    assert_eq!(fresh.generation(), binding.generation() + 1);
}

struct PausedBinding {
    broker: BrokerHandle,
    captured: Arc<Notify>,
    resume: Arc<Notify>,
}

impl QueueDeleteBackend for PausedBinding {
    async fn bind_queue_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> Result<EntityBinding, Refusal> {
        let binding = self.broker.bind_queue_delete(namespace, path).await?;
        self.captured.notify_one();
        self.resume.notified().await;
        Ok(binding)
    }

    async fn hide_queue(&self, binding: EntityBinding) -> Result<(), Refusal> {
        self.broker.hide_queue(binding).await
    }
}

#[tokio::test]
async fn stale_wire_delete_does_not_hide_recreated_queue() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let owner = spawning_owner(store.clone());
    let handle = owner.handle();
    let path = EntityPath::new("orders").unwrap();
    let initial = setup_queue(&handle, &path, 1).await;
    let captured = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut fixture = delete_fixture(
        owner,
        PausedBinding {
            broker: handle.clone(),
            captured: captured.clone(),
            resume: resume.clone(),
        },
    )
    .await;
    let client = fixture.client();
    let port = fixture.port;
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let request = exchange(
            &client,
            port,
            "DELETE",
            "/orders?api-version=2024-05",
            "entity",
            "",
            "",
        );
        let replace = async {
            tokio::time::timeout(IO_LIMIT, captured.notified())
                .await
                .unwrap();
            let RetirementStart::Hidden(receipt) = handle
                .admin_retire(EntityBindingKind::Queue, initial.clone())
                .await
                .unwrap()
            else {
                panic!("the original queue must be hidden");
            };
            tokio::time::timeout(IO_LIMIT, async {
                while handle
                    .admin_retirement_status(receipt.clone())
                    .await
                    .unwrap()
                    == RetirementStatus::Cleaning
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let fresh = setup_queue(&handle, &path, 1).await;
            assert_eq!(fresh.generation(), initial.generation() + 1);
            let snapshot = store.snapshot().unwrap();
            resume.notify_one();
            snapshot
        };
        let (reply, snapshot) = tokio::join!(request, replace);
        assert!(reply.starts_with("HTTP/1.1 404 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), snapshot);
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
    let queue = machine.bind_entity(&namespace(), &path).unwrap();
    assert_eq!(queue.generation(), initial.generation() + 1);
    assert_eq!(
        machine
            .message(&namespace(), &path, domain::SequenceNumber::new(2))
            .unwrap()
            .unwrap()
            .body,
        [42],
    );
}

#[tokio::test]
async fn queue_delete_without_retirement_owner_refuses_before_mutation() {
    let store = storage::MemoryStore::default();
    let owner = Broker::spawn(LocalProposer::new(
        StateMachine::new(store.clone()),
        ManualClock::at(10),
    ));
    let handle = owner.handle();
    setup_queue(&handle, &EntityPath::new("orders").unwrap(), 1).await;
    let before = store.snapshot().unwrap();
    let mut fixture = delete_fixture(owner, handle).await;
    let client = fixture.client();
    let port = fixture.port;
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let reply = exchange(
            &client,
            port,
            "DELETE",
            "/orders?api-version=2024-05",
            "entity",
            "",
            "",
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 501 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), before);
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
}

#[tokio::test]
#[ignore = "requires the two approved .NET pin builds and custody arguments"]
async fn pinned_clients_delete_on_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let owner = spawning_owner(provider.open().unwrap());
    let handle = owner.handle();
    run_pinned_clients(delete_fixture(owner, handle).await, "queue-delete").await;
    let machine = StateMachine::new(provider.open().unwrap());
    for selector in ["declared-current", "previous"] {
        let queue = EntityPath::new(format!("sdk-queue-{selector}")).unwrap();
        assert!(machine.admin_queue(&namespace(), &queue).unwrap().is_none());
    }
}
