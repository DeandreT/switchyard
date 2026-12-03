use admin_api::atom::{
    https::Refusal,
    queue_delete::QueueDelete,
    subscription_delete::{SubscriptionDelete, SubscriptionDeleteBackend},
    topic_delete::{TopicDelete, TopicDeleteBackend},
};
use domain::{EntityBinding, EntityBindingKind, MessageInput};
use server::{Clock, RetirementStart, RetirementStatus};
use storage::{Key, MemoryStore, StoreSnapshot, Value};
use tokio::sync::Notify;

use super::{queue_delete::HideOnlyClock, *};

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

pub(super) fn owner(store: impl StateStore, clock: impl Clock) -> Broker {
    Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store), clock),
        namespace(),
    )
}

pub(super) async fn fixture(broker: Broker, backend: impl SubscriptionDeleteBackend) -> Fixture {
    let topics = broker.handle();
    fixture_with_topics(broker, backend, topics).await
}

pub(super) async fn fixture_with_topics(
    broker: Broker,
    backend: impl SubscriptionDeleteBackend,
    topics: impl TopicDeleteBackend,
) -> Fixture {
    let ns = namespace();
    let definitions =
        SubscriptionDefinitions::new(ns.clone(), broker.handle(), classify_admin_error);
    let queues = QueueDelete::new(ns.clone(), definitions, broker.handle());
    let handler = SubscriptionDelete::new(ns, TopicDelete::new(queues, topics), backend);
    let mut policy = admin_tls::policy();
    policy["bindings"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "subject": "member",
            "scope": format!("{}/orders/subscriptions/workers", admin_tls::ROOT),
            "permissions": ["manage"],
        }));
    Fixture::with_policy(broker, handler, policy).await
}

struct TopicFixture {
    topic: EntityPath,
    member: SubscriptionName,
    sibling: SubscriptionName,
}

impl TopicFixture {
    fn new(topic: &str) -> Self {
        Self {
            topic: EntityPath::new(topic).unwrap(),
            member: SubscriptionName::new("workers").unwrap(),
            sibling: SubscriptionName::new("workers-extra").unwrap(),
        }
    }

    fn target(&self) -> EntityPath {
        self.topic.subscription(&self.member).unwrap()
    }

    fn uri(&self, member: &SubscriptionName) -> String {
        format!("/{}/Subscriptions/{member}?api-version=2024-05", self.topic)
    }

    // Includes parent config, allocation counters, every sibling/shadow row,
    // and any unrelated owner. Ignore only Clock and the exact target job scope.
    fn survivors(&self, snapshot: &StoreSnapshot) -> Vec<(Key, Value)> {
        let ns = namespace();
        let target = self.target();
        let shadow = target.dead_letter_queue().unwrap();
        let membership = keys::topic_subscription(&ns, &self.topic, &self.member);
        snapshot
            .entries()
            .iter()
            .filter(|(key, _)| {
                key != &keys::clock()
                    && key != &membership
                    && !matches!(
                        keys::entity_scope_parts(key),
                        Some((scope, owner)) if scope == ns.as_str()
                            && (owner == target.as_str() || owner == shadow.as_str())
                    )
            })
            .cloned()
            .collect()
    }

    async fn create_member(&self, broker: &BrokerHandle, name: &SubscriptionName) {
        let entity = self.topic.subscription(name).unwrap();
        assert_eq!(
            broker
                .submit(
                    namespace(),
                    self.topic.clone(),
                    CommandKind::CreateSubscription {
                        name: name.clone(),
                        config: SubscriptionConfig {
                            max_delivery_count: 17,
                            ..SubscriptionConfig::default()
                        },
                    },
                )
                .await
                .unwrap(),
            CommandOutcome::SubscriptionCreated { entity },
        );
    }

    async fn seed(&self, broker: &BrokerHandle) -> EntityBinding {
        assert_eq!(
            broker
                .submit(
                    namespace(),
                    self.topic.clone(),
                    CommandKind::CreateTopic {
                        config: TopicConfig::default(),
                    },
                )
                .await
                .unwrap(),
            CommandOutcome::TopicCreated,
        );
        self.create_member(broker, &self.member).await;
        self.create_member(broker, &self.sibling).await;
        self.publish(broker, "to-dead-letter").await;
        for name in [&self.member, &self.sibling] {
            let path = self.topic.subscription(name).unwrap();
            let CommandOutcome::Received(Some(delivery)) = broker
                .submit(
                    namespace(),
                    path.clone(),
                    CommandKind::Receive {
                        mode: ReceiveMode::PeekLock,
                        lock_duration_millis: None,
                        session: None,
                    },
                )
                .await
                .unwrap()
            else {
                panic!("the fan-out copy must be receivable");
            };
            broker
                .submit(
                    namespace(),
                    path,
                    CommandKind::DeadLetter {
                        sequence: delivery.sequence,
                        lock_token: delivery.lock.unwrap().token,
                        reason: "fixture".into(),
                        description: String::new(),
                        replacement_envelope: None,
                    },
                )
                .await
                .unwrap();
        }
        self.publish(broker, "ready").await;
        broker
            .bind_entity(namespace(), self.target())
            .await
            .unwrap()
    }

    async fn publish(&self, broker: &BrokerHandle, id: &str) {
        let result = broker
            .submit(
                namespace(),
                self.topic.clone(),
                CommandKind::SendBatch {
                    messages: vec![MessageInput {
                        message_id: id.into(),
                        body: id.as_bytes().to_vec(),
                        ..Default::default()
                    }],
                },
            )
            .await
            .unwrap();
        assert!(matches!(result, CommandOutcome::Published { .. }));
    }
}

#[tokio::test]
async fn subscription_delete_hides_only_the_authorized_child_and_reopens_cleanup() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let topic = TopicFixture::new("orders");
    let clock = HideOnlyClock::default();
    let broker = owner(store.clone(), clock.clone());
    let handle = broker.handle();
    let binding = topic.seed(&handle).await;
    let mut fixture = fixture(broker, handle).await;
    let client = fixture.client();
    let port = fixture.port;
    let retirement = fixture.listener.retirement_handle();
    let before = store.snapshot().unwrap();
    let survivors = topic.survivors(&before);
    let calls = async {
        let target = topic.uri(&topic.member);
        let sibling = topic.uri(&topic.sibling);
        let runtime = format!("{target}&enrich=False");
        for (path, who, header, body, status) in [
            (target.as_str(), "sender", "", "", 403),
            (target.as_str(), "foreign", "", "", 403),
            (sibling.as_str(), "member", "", "", 403),
            (
                "/other/subscriptions/workers?api-version=2024-05",
                "member",
                "",
                "",
                403,
            ),
            ("/orders?api-version=2024-05", "member", "", "", 403),
            ("/missing?api-version=2024-05", "operator", "", "", 404),
            (
                "/orders/subscriptions?api-version=2024-05",
                "operator",
                "",
                "",
                400,
            ),
            (
                "/orders/subscriptions/missing?api-version=2024-05",
                "operator",
                "",
                "",
                404,
            ),
            (
                "/orders/subscriptions/workers/$DeadLetterQueue?api-version=2024-05",
                "operator",
                "",
                "",
                400,
            ),
            (runtime.as_str(), "member", "", "", 400),
            (target.as_str(), "member", "If-Match: *\r\n", "", 400),
            (
                target.as_str(),
                "member",
                "ServiceBusDlqSupplementaryAuthorization: fixture\r\n",
                "",
                400,
            ),
            (target.as_str(), "member", "", "unexpected body", 415),
        ] {
            let reply = exchange(&client, port, "DELETE", path, who, header, body).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
        }
        assert_eq!(store.snapshot().unwrap(), before);
        clock.allow_hide_only();
        let reply = exchange(&client, port, "DELETE", &target, "member", "", "").await;
        let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
        assert!(
            headers.starts_with("HTTP/1.1 200 ") && body.is_empty(),
            "{reply}"
        );
        for (path, status) in [
            (target, 404),
            (sibling, 200),
            ("/orders?api-version=2024-05".into(), 200),
        ] {
            let path = format!("{path}&enrich=False");
            let reply = exchange(&client, port, "GET", &path, "operator", "", "").await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
        }
        assert_eq!(topic.survivors(&store.snapshot().unwrap()), survivors);
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);

    let store = provider.open().unwrap();
    let machine = StateMachine::new(store.clone());
    let ns = namespace();
    let path = topic.target();
    assert!(
        machine
            .admin_subscription(&ns, &topic.topic, &topic.member)
            .unwrap()
            .is_none()
    );
    assert!(
        machine
            .queue_config(&ns, &path.dead_letter_queue().unwrap())
            .unwrap()
            .is_none()
    );
    assert!(!machine.retirement_complete(&binding).unwrap());
    assert_eq!(machine.ready_sequences(&ns, &path, 10).unwrap().len(), 1);
    assert_eq!(
        machine
            .dead_lettered_sequences(&ns, &path, 10)
            .unwrap()
            .len(),
        1
    );
    let broker = owner(store.clone(), ManualClock::at(1_000));
    tokio::time::timeout(IO_LIMIT, async {
        while !machine.retirement_complete(&binding).unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(topic.survivors(&store.snapshot().unwrap()), survivors);
    assert!(machine.ready_sequences(&ns, &path, 10).unwrap().is_empty());
    assert!(
        machine
            .dead_lettered_sequences(&ns, &path, 10)
            .unwrap()
            .is_empty()
    );
    drop(broker);
}

struct PausedBinding {
    broker: BrokerHandle,
    captured: Arc<Notify>,
    release: Arc<Notify>,
}

impl SubscriptionDeleteBackend for PausedBinding {
    async fn bind_subscription_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> Result<EntityBinding, Refusal> {
        let binding = self
            .broker
            .bind_subscription_delete(namespace, path)
            .await?;
        self.captured.notify_one();
        self.release.notified().await;
        Ok(binding)
    }

    async fn hide_subscription(&self, binding: EntityBinding) -> Result<(), Refusal> {
        self.broker.hide_subscription(binding).await
    }
}

#[tokio::test]
async fn stale_subscription_delete_cannot_hide_the_recreated_child() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let broker = owner(store.clone(), ManualClock::at(1_000));
    let handle = broker.handle();
    let topic = TopicFixture::new("orders");
    let original = topic.seed(&handle).await;
    let captured = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut fixture = fixture(
        broker,
        PausedBinding {
            broker: handle.clone(),
            captured: captured.clone(),
            release: release.clone(),
        },
    )
    .await;
    let client = fixture.client();
    let port = fixture.port;
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let path = topic.uri(&topic.member);
        let late = exchange(&client, port, "DELETE", &path, "member", "", "");
        let recreate = async {
            tokio::time::timeout(IO_LIMIT, captured.notified())
                .await
                .unwrap();
            let RetirementStart::Hidden(receipt) = handle
                .admin_retire(EntityBindingKind::Subscription, original.clone())
                .await
                .unwrap()
            else {
                panic!("only the original subscription is hidden");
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
            topic.create_member(&handle, &topic.member).await;
            topic.publish(&handle, "new incarnation").await;
            let current = handle
                .bind_entity(namespace(), topic.target())
                .await
                .unwrap();
            assert_eq!(current.generation(), original.generation() + 1);
            let before = store.snapshot().unwrap();
            release.notify_one();
            before
        };
        let (reply, before) = tokio::join!(late, recreate);
        assert!(reply.starts_with("HTTP/1.1 404 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), before);
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
    let path = topic.target();
    let ns = namespace();
    assert_eq!(
        machine.bind_entity(&ns, &path).unwrap().generation(),
        original.generation() + 1
    );
    let sequences = machine.ready_sequences(&ns, &path, 10).unwrap();
    assert_eq!(sequences.len(), 1);
    assert_eq!(
        machine
            .message(&ns, &path, sequences[0])
            .unwrap()
            .unwrap()
            .body,
        b"new incarnation"
    );
}

#[tokio::test]
async fn subscription_delete_without_local_retirement_refuses_before_binding() {
    let store = MemoryStore::default();
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(store.clone()),
        ManualClock::at(1_000),
    ));
    let handle = broker.handle();
    let topic = TopicFixture::new("orders");
    topic.seed(&handle).await;
    let before = store.snapshot().unwrap();
    let mut fixture = fixture(broker, handle).await;
    let client = fixture.client();
    let port = fixture.port;
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        for path in [
            topic.uri(&topic.member),
            "/orders/subscriptions/absent?api-version=2024-05".into(),
        ] {
            let reply = exchange(&client, port, "DELETE", &path, "operator", "", "").await;
            assert!(reply.starts_with("HTTP/1.1 501 "), "{reply}");
        }
        assert_eq!(store.snapshot().unwrap(), before);
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
}

#[tokio::test]
#[ignore = "requires both approved .NET pins rebuilt from this source and custody arguments"]
async fn pinned_clients_delete_subscription_over_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let broker = owner(store.clone(), ManualClock::at(1_000));
    let handle = broker.handle();
    let topics = ["declared-current", "previous"]
        .map(|pin| TopicFixture::new(&format!("sdk-sub-delete-{pin}")));
    for topic in &topics {
        topic.seed(&handle).await;
    }
    run_pinned_clients(fixture(broker, handle).await, "subscription-delete").await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
    let ns = namespace();
    for topic in &topics {
        assert!(
            machine
                .admin_subscription(&ns, &topic.topic, &topic.member)
                .unwrap()
                .is_none()
        );
        assert!(machine.admin_topic(&ns, &topic.topic).unwrap().is_some());
        let sibling = topic.topic.subscription(&topic.sibling).unwrap();
        assert_eq!(machine.ready_sequences(&ns, &sibling, 10).unwrap().len(), 1);
        assert_eq!(
            machine
                .dead_lettered_sequences(&ns, &sibling, 10)
                .unwrap()
                .len(),
            1
        );
    }
}
