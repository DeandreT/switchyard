use super::*;

const CREATE: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M0.001S</LockDuration><RequiresSession>true</RequiresSession>",
    "<DefaultMessageTimeToLive>PT10S</DefaultMessageTimeToLive>",
    "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
    "<DeadLetteringOnFilterEvaluationExceptions>true</DeadLetteringOnFilterEvaluationExceptions>",
    "<MaxDeliveryCount>14</MaxDeliveryCount>",
    r#"<DefaultRuleDescription><Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="TrueFilter">"#,
    "<SqlExpression>1=1</SqlExpression><Parameters /></Filter><Name>$Default</Name></DefaultRuleDescription>",
    "</SubscriptionDescription></content></entry>",
);

const UPDATE: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    "<LockDuration>PT1M0.001S</LockDuration><RequiresSession>true</RequiresSession>",
    "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
    "<DeadLetteringOnFilterEvaluationExceptions>false</DeadLetteringOnFilterEvaluationExceptions>",
    "<MaxDeliveryCount>17</MaxDeliveryCount></SubscriptionDescription></content></entry>",
);

async fn seed(broker: &BrokerHandle, ns: &NamespaceName, topic: &EntityPath) {
    broker
        .submit(
            ns.clone(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig {
                    max_message_bytes: 128 * 1024,
                    ..TopicConfig::default()
                },
            },
        )
        .await
        .unwrap();
    create_children(broker, ns, topic).await;
}

fn verify_reopen(machine: &StateMachine<impl StateStore>, ns: &NamespaceName, topic: &EntityPath) {
    let name = SubscriptionName::new("selected").unwrap();
    let subscription = machine
        .admin_subscription(ns, topic, &name)
        .unwrap()
        .unwrap();
    assert_eq!(
        subscription.config,
        SubscriptionConfig {
            lock_duration_millis: 60_001,
            max_delivery_count: 17,
            default_time_to_live_millis: None,
            dead_lettering_on_message_expiration: false,
            dead_lettering_on_filter_evaluation_exceptions: false,
            requires_session: true,
        }
    );
    let shadow = subscription.path.dead_letter_queue().unwrap();
    for (path, requires_session) in [(subscription.path, true), (shadow, false)] {
        let config = machine.queue_config(ns, &path).unwrap().unwrap();
        assert_eq!(config.max_message_bytes, 128 * 1024);
        assert_eq!(config.requires_session, requires_session);
    }
    assert_eq!(
        machine.admin_topic(ns, topic).unwrap().unwrap().config,
        TopicConfig {
            max_message_bytes: 128 * 1024,
            ..TopicConfig::default()
        }
    );
    for (name, config) in children() {
        assert_eq!(
            machine
                .admin_subscription(ns, topic, &name)
                .unwrap()
                .unwrap()
                .config,
            config
        );
    }
}

async fn ordinary<P: StoreProvider>(provider: P) {
    let store = provider.open().unwrap();
    let mut fixture = Fixture::open(store.clone()).await;
    let client = fixture.client();
    let port = fixture.port;
    let broker = fixture.broker.handle();
    let ns = NamespaceName::new("tenant").unwrap();
    let topic = EntityPath::new("events").unwrap();
    seed(&broker, &ns, &topic).await;
    let retirement = fixture.listener.retirement_handle();
    let calls = async {
        let put = "/events/Subscriptions/selected?api-version=2024-05";
        let get = "/events/Subscriptions/selected?api-version=2024-05&enrich=False";
        let media = "Content-Type: application/atom+xml\r\n";
        let update = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
        let supplementary = "Content-Type: application/atom+xml\r\nServiceBusSupplementaryAuthorization: fixture\r\n";
        let before = store.snapshot().unwrap();
        let invalid_rule = CREATE.replace("1=1", "1=0");
        for (target, who, headers, body, expected) in [
            (put, "entity", media, CREATE, 403),
            (put, "operator", update, UPDATE, 404),
            (put, "operator", media, &invalid_rule, 400),
            (put, "operator", supplementary, CREATE, 400),
            (
                "/missing/Subscriptions/selected?api-version=2024-05",
                "operator",
                media,
                CREATE,
                404,
            ),
            (
                "/events/Subscriptions?api-version=2024-05",
                "operator",
                media,
                CREATE,
                400,
            ),
        ] {
            let response = exchange(&client, port, "PUT", target, who, headers, body).await;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {expected} ")),
                "{response}"
            );
        }
        assert_eq!(store.snapshot().unwrap(), before);
        let response = exchange(&client, port, "PUT", put, "operator", media, CREATE).await;
        assert!(
            response.starts_with("HTTP/1.1 201 ") && response.contains("<SubscriptionDescription "),
            "{response}"
        );
        let active = store.snapshot().unwrap();
        let immutable = UPDATE.replace(">true<", ">false<");
        let response = exchange(&client, port, "PUT", put, "operator", update, &immutable).await;
        assert!(response.starts_with("HTTP/1.1 400 "), "{response}");
        let response = exchange(&client, port, "PUT", put, "operator", media, CREATE).await;
        assert!(response.starts_with("HTTP/1.1 409 "), "{response}");
        let response = exchange(&client, port, "PUT", put, "operator", update, BODY).await;
        assert!(response.starts_with("HTTP/1.1 400 "), "{response}");
        assert_eq!(store.snapshot().unwrap(), active);
        let response = exchange(&client, port, "PUT", put, "operator", update, UPDATE).await;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let response = exchange(&client, port, "GET", get, "operator", "", "").await;
        assert!(
            response.starts_with("HTTP/1.1 200 ")
                && response.contains("<MaxDeliveryCount>17</MaxDeliveryCount>"),
            "{response}"
        );
        retirement.request();
    };
    tokio::join!(fixture.listener.serve(), calls);
    fixture.finish().await;
    drop(store);
    verify_reopen(&StateMachine::new(provider.open().unwrap()), &ns, &topic);
}

#[tokio::test]
async fn real_https_subscription_definitions_preserve_siblings_on_memory_and_reopened_fjall() {
    ordinary(MemoryProvider::new()).await;
    ordinary(DurableProvider::temporary().unwrap().preserving_failures()).await;
}

#[tokio::test]
#[ignore = "requires the two approved .NET pin builds and custody arguments"]
async fn pinned_subscription_clients_create_get_and_update_on_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let owner = subscription_delete::owner(provider.open().unwrap(), ManualClock::at(1_000));
    let broker = owner.handle();
    let fixture = subscription_delete::fixture(owner, broker.clone()).await;
    let ns = NamespaceName::new("tenant").unwrap();
    let topics = ["declared-current", "previous"]
        .map(|selector| EntityPath::new(format!("sdk-subscriptions-{selector}")).unwrap());
    for topic in &topics {
        seed(&broker, &ns, topic).await;
    }
    run_pinned_clients(fixture, "subscription-definitions").await;
    let machine = StateMachine::new(provider.open().unwrap());
    for topic in &topics {
        verify_reopen(&machine, &ns, topic);
    }
}
