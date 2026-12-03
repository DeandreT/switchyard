use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

use admin_api::atom::{
    https::Refusal,
    topic_delete::{TopicDeleteBackend, TopicDeleteOutcome},
};
use domain::{EntityBinding, MessageInput};
use server::{RetirementReceipt, RetirementStart, RetirementStatus};
use storage::{Key, Mutation, StorageError, StoreSnapshot, Value, WriteBatch};
use tokio::sync::Notify;

use super::*;

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn owner(store: impl StateStore) -> Broker {
    Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store), ManualClock::at(1_000)),
        namespace(),
    )
}

async fn listener(broker: Broker, backend: impl TopicDeleteBackend) -> Fixture {
    let handle = broker.handle();
    subscription_delete::fixture_with_topics(broker, handle, backend).await
}

async fn create_topic(handle: &BrokerHandle, path: &EntityPath) -> EntityBinding {
    let ns = namespace();
    assert_eq!(
        handle
            .submit(
                ns.clone(),
                path.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default()
                }
            )
            .await
            .unwrap(),
        CommandOutcome::TopicCreated,
    );
    handle.bind_entity(ns, path.clone()).await.unwrap()
}

async fn retire(handle: &BrokerHandle, binding: EntityBinding) -> RetirementReceipt {
    let RetirementStart::Hidden(receipt) =
        handle.admin_retire(binding.kind(), binding).await.unwrap()
    else {
        panic!("expected an atomic hide");
    };
    receipt
}

async fn await_cleanup(handle: &BrokerHandle, receipt: RetirementReceipt) {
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
}

#[derive(Clone, Default)]
struct CleanupControl {
    held: Arc<Mutex<Vec<Key>>>,
    count_prefix: Arc<Mutex<Option<Key>>>,
    committed_pages: Arc<AtomicUsize>,
    blocked_pages: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct ControlledStore<S> {
    store: S,
    control: CleanupControl,
}

impl<S: StateStore> StateStore for ControlledStore<S> {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.store.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        // Only a cleanup batch touches an already retired child's message.
        let held = self.control.held.lock().unwrap();
        if batch
            .mutations()
            .iter()
            .any(|mutation| matches!(mutation, Mutation::Delete { key } if held.contains(key)))
        {
            self.control.blocked_pages.fetch_add(1, Ordering::Relaxed);
            return Err(StorageError::Backend {
                operation: "retire fixture child",
                detail: "fixture holds this cleanup page".into(),
            });
        }
        let prefix = self.control.count_prefix.lock().unwrap();
        let deletes = prefix.as_ref().map_or(0, |prefix| {
            batch.mutations().iter().filter(|mutation| {
                matches!(mutation, Mutation::Delete { key } if key.starts_with(prefix))
            }).count()
        });
        assert!(deletes <= domain::MAX_RETIREMENT_KEYS as usize);
        self.store.apply(batch)?;
        if deletes != 0 {
            self.control.committed_pages.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.store.snapshot()
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.store.scan_from(prefix, start, limit)
    }

    fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        self.store.scan_keys(prefix, limit)
    }
}

fn first_message(store: &impl StateStore, prefix: &[u8]) -> Key {
    store
        .scan_keys(prefix, 1)
        .unwrap()
        .pop()
        .expect("a retained fixture message")
}

async fn seed_waiting(
    handle: &BrokerHandle,
    control: &CleanupControl,
    store: &impl StateStore,
    topic: &EntityPath,
) -> (EntityBinding, RetirementReceipt) {
    let binding = create_topic(handle, topic).await;
    let ns = namespace();
    create_children(handle, &ns, topic).await;
    handle
        .submit(
            ns.clone(),
            topic.clone(),
            CommandKind::CreateSubscription {
                name: SubscriptionName::new("third").unwrap(),
                config: SubscriptionConfig::default(),
            },
        )
        .await
        .unwrap();
    handle
        .submit(
            ns.clone(),
            topic.clone(),
            CommandKind::SendBatch {
                messages: (0..96)
                    .map(|index| MessageInput {
                        message_id: format!("message-{index}"),
                        body: vec![42],
                        ..MessageInput::default()
                    })
                    .collect(),
            },
        )
        .await
        .unwrap();
    let child = topic
        .subscription(&SubscriptionName::new("first").unwrap())
        .unwrap();
    let prefix = keys::message_prefix(&ns, &child);
    control
        .held
        .lock()
        .unwrap()
        .push(first_message(store, &prefix));
    let child_binding = handle.bind_entity(ns, child).await.unwrap();
    (binding, retire(handle, child_binding).await)
}

#[tokio::test]
async fn topic_delete_waits_for_child_then_hides_and_resumes_cleanup_after_reopen() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let control = CleanupControl::default();
    let broker = owner(ControlledStore {
        store: store.clone(),
        control: control.clone(),
    });
    let handle = broker.handle();
    let waiting = EntityPath::new("waiting").unwrap();
    let empty = EntityPath::new("empty").unwrap();
    let unrelated = EntityPath::new("unrelated").unwrap();
    let (waiting_binding, pending_child) = seed_waiting(&handle, &control, &store, &waiting).await;
    let empty_binding = create_topic(&handle, &empty).await;
    let unaffected = create_topic(&handle, &unrelated).await;
    let ns = namespace();
    let mut fixture = listener(broker, handle.clone()).await;
    let client = fixture.client();
    let port = fixture.port;
    let stop = fixture.listener.retirement_handle();
    let calls = async {
        let response = exchange(
            &client,
            port,
            "DELETE",
            "/waiting?api-version=2024-05",
            "entity",
            "",
            "",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 403 "), "{response}");
        let response = exchange(
            &client,
            port,
            "DELETE",
            "/waiting?api-version=2024-05",
            "operator",
            "",
            "",
        )
        .await;
        assert!(
            response.starts_with("HTTP/1.1 409 ") && response.contains("topic is still live"),
            "{response}"
        );
        assert_eq!(
            handle
                .bind_entity(ns.clone(), waiting.clone())
                .await
                .unwrap(),
            waiting_binding
        );
        assert_eq!(
            handle
                .admin_retirement_status(pending_child.clone())
                .await
                .unwrap(),
            RetirementStatus::Cleaning
        );
        let response = exchange(
            &client,
            port,
            "DELETE",
            "/empty?api-version=2024-05",
            "operator",
            "",
            "",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert_eq!(response.split_once("\r\n\r\n").unwrap().1, "");
        stop.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);

    let store = provider.open().unwrap();
    let machine = StateMachine::new(store.clone());
    assert!(machine.admin_topic(&ns, &empty).unwrap().is_none());
    assert!(
        !machine
            .retirement_complete(pending_child.binding())
            .unwrap()
    );
    assert_eq!(machine.bind_entity(&ns, &unrelated).unwrap(), unaffected);
    let remaining_name = SubscriptionName::new("second").unwrap();
    assert!(
        machine
            .admin_subscription(&ns, &waiting, &remaining_name)
            .unwrap()
            .is_some()
    );
    let remaining = waiting.subscription(&remaining_name).unwrap();
    let third_name = SubscriptionName::new("third").unwrap();
    let third = waiting.subscription(&third_name).unwrap();
    let remaining_prefix = keys::message_prefix(&ns, &remaining);
    let third_prefix = keys::message_prefix(&ns, &third);
    *control.held.lock().unwrap() = vec![first_message(&store, &third_prefix)];
    let broker = owner(ControlledStore {
        store: store.clone(),
        control: control.clone(),
    });
    let handle = broker.handle();
    await_cleanup(&handle, pending_child).await;
    *control.count_prefix.lock().unwrap() = Some(remaining_prefix.clone());
    control.blocked_pages.store(0, Ordering::Relaxed);
    let mut fixture = listener(broker, handle.clone()).await;
    let client = fixture.client();
    let port = fixture.port;
    let stop = fixture.listener.retirement_handle();
    let calls = async {
        let response = exchange(
            &client,
            port,
            "DELETE",
            "/waiting?api-version=2024-05",
            "operator",
            "",
            "",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert_eq!(response.split_once("\r\n\r\n").unwrap().1, "");
        let response = exchange(
            &client,
            port,
            "GET",
            "/waiting?api-version=2024-05&enrich=False",
            "operator",
            "",
            "",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
        // Let the topic owner commit second's bounded pages and then hold
        // third's cleanup so the following reopen resumes a real frontier.
        tokio::time::timeout(IO_LIMIT, async {
            while control.blocked_pages.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(control.committed_pages.load(Ordering::Relaxed) >= 2);
        stop.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(machine);
    drop(store);

    let store = provider.open().unwrap();
    let machine = StateMachine::new(store.clone());
    assert!(machine.admin_topic(&ns, &waiting).unwrap().is_none());
    assert!(!machine.retirement_complete(&waiting_binding).unwrap());
    assert!(
        machine
            .admin_subscription(&ns, &waiting, &remaining_name)
            .unwrap()
            .is_none()
    );
    assert!(
        machine
            .admin_subscription(&ns, &waiting, &third_name)
            .unwrap()
            .is_none()
    );
    assert!(store.scan_keys(&remaining_prefix, 1).unwrap().is_empty());
    assert!(!store.scan_keys(&third_prefix, 1).unwrap().is_empty());
    let broker = owner(store.clone());
    tokio::time::timeout(IO_LIMIT, async {
        while !machine.retirement_complete(&waiting_binding).unwrap()
            || !machine.retirement_complete(&empty_binding).unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(store.scan_keys(&third_prefix, 1).unwrap().is_empty());
    let fresh = create_topic(&broker.handle(), &waiting).await;
    assert_ne!(fresh.generation(), waiting_binding.generation());
    assert_eq!(machine.bind_entity(&ns, &unrelated).unwrap(), unaffected);
}

struct PausedTopic {
    broker: BrokerHandle,
    captured: Arc<Notify>,
    resume: Arc<Notify>,
}

impl TopicDeleteBackend for PausedTopic {
    async fn retire_topic(&self, binding: EntityBinding) -> Result<TopicDeleteOutcome, Refusal> {
        self.captured.notify_one();
        self.resume.notified().await;
        self.broker.retire_topic(binding).await
    }
}

#[tokio::test]
async fn topic_delete_stale_binding_does_not_hide_recreated_topic() {
    let provider = MemoryProvider::new();
    let store = provider.open().unwrap();
    let broker = owner(store.clone());
    let handle = broker.handle();
    let path = EntityPath::new("replace").unwrap();
    let original = create_topic(&handle, &path).await;
    let captured = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut fixture = listener(
        broker,
        PausedTopic {
            broker: handle.clone(),
            captured: captured.clone(),
            resume: resume.clone(),
        },
    )
    .await;
    let client = fixture.client();
    let port = fixture.port;
    let stop = fixture.listener.retirement_handle();
    let calls = async {
        let request = exchange(
            &client,
            port,
            "DELETE",
            "/replace?api-version=2024-05",
            "operator",
            "",
            "",
        );
        let replace = async {
            tokio::time::timeout(IO_LIMIT, captured.notified())
                .await
                .unwrap();
            await_cleanup(&handle, retire(&handle, original.clone()).await).await;
            let fresh = create_topic(&handle, &path).await;
            assert_ne!(fresh.generation(), original.generation());
            let after = store.snapshot().unwrap();
            resume.notify_one();
            after
        };
        let (response, after) = tokio::join!(request, replace);
        assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
        assert_eq!(store.snapshot().unwrap(), after);
        stop.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
}

#[tokio::test]
#[ignore = "requires the two approved .NET pin builds and custody arguments"]
async fn pinned_clients_distinguish_topic_hide_and_waiting_on_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let control = CleanupControl::default();
    let store = provider.open().unwrap();
    let broker = owner(ControlledStore {
        store: store.clone(),
        control: control.clone(),
    });
    let handle = broker.handle();
    for selector in ["declared-current", "previous"] {
        let empty = EntityPath::new(format!("sdk-delete-empty-{selector}")).unwrap();
        let waiting = EntityPath::new(format!("sdk-delete-waiting-{selector}")).unwrap();
        create_topic(&handle, &empty).await;
        seed_waiting(&handle, &control, &store, &waiting).await;
        let queue = EntityPath::new(format!("sdk-delete-queue-{selector}")).unwrap();
        assert_eq!(
            handle
                .submit(
                    namespace(),
                    queue,
                    CommandKind::CreateQueue {
                        config: QueueConfig::default()
                    }
                )
                .await
                .unwrap(),
            CommandOutcome::QueueCreated
        );
    }
    run_pinned_clients(listener(broker, handle).await, "topic-delete").await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
    for selector in ["declared-current", "previous"] {
        let empty = EntityPath::new(format!("sdk-delete-empty-{selector}")).unwrap();
        let waiting = EntityPath::new(format!("sdk-delete-waiting-{selector}")).unwrap();
        let queue = EntityPath::new(format!("sdk-delete-queue-{selector}")).unwrap();
        assert!(machine.admin_topic(&namespace(), &empty).unwrap().is_none());
        assert!(machine.admin_queue(&namespace(), &queue).unwrap().is_none());
        assert!(
            machine
                .admin_topic(&namespace(), &waiting)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            machine
                .admin_subscription(
                    &namespace(),
                    &waiting,
                    &SubscriptionName::new("second").unwrap(),
                )
                .unwrap()
                .unwrap()
                .config,
            children()[1].1
        );
    }
}
