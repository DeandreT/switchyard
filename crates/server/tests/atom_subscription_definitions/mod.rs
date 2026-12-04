use super::*;
use amqp::{
    ApplicationProperties, Body, ClientConnection, ClientReceiver, ClientSender, ClientSession,
    Message, Outcome, Properties, Value,
};
use domain::{RuleFilter, SqlRuleFilter};

const WEST_FILTER: &str = "user.region = 'west'";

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
    let default = domain::RuleName::new("$Default").unwrap();
    let rule_key = keys::subscription_rule(ns, &subscription.path, &default);
    let rule = machine.store().get(&rule_key).unwrap().unwrap();
    assert_eq!(rule[0], domain::codec::VALUE_FORMAT_V1);
    assert_eq!(
        domain::codec::rule::decode(&rule).unwrap().filter,
        RuleFilter::True
    );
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

fn assert_filtered_rule(
    store: impl StateStore,
    ns: &NamespaceName,
    topic: &EntityPath,
    name: &str,
) {
    let path = topic
        .subscription(&SubscriptionName::new(name).unwrap())
        .unwrap();
    let default = domain::RuleName::new("$Default").unwrap();
    let rule_key = keys::subscription_rule(ns, &path, &default);
    let raw = store.get(&rule_key).unwrap().unwrap();
    assert_eq!(raw[0], domain::codec::rule::VALUE_FORMAT_V2);
    let rules = StateMachine::new(store)
        .admin_rule_catalog(ns, &path)
        .unwrap();
    assert_eq!(rules.len(), 1);
    let rule = &rules[0];
    assert_eq!(rule.name, default);
    assert_eq!(rule.name.display_name(), domain::DEFAULT_RULE_NAME);
    assert_eq!(
        rule.filter,
        RuleFilter::Sql(SqlRuleFilter::new(WEST_FILTER))
    );
    assert!(rule.action.is_none());
}

pub(super) async fn publish_region_pair(
    address: std::net::SocketAddr,
    topic: &str,
    target: &str,
    matched: &str,
) {
    let mut connection = ClientConnection::builder()
        .container_id("atom-filter")
        .open(format!("amqp://{address}").as_str())
        .await
        .unwrap();
    let mut session = ClientSession::begin(&mut connection).await.unwrap();
    let mut sender = ClientSender::attach(&mut session, "publisher", topic)
        .await
        .unwrap();
    let nonmatch = if matched == "east" { "west" } else { "east" };
    for region in [nonmatch, matched] {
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
        assert!(matches!(
            sender.send(message).await.unwrap(),
            Outcome::Accepted(_)
        ));
    }
    let mut receiver = ClientReceiver::attach(&mut session, "filtered", target)
        .await
        .unwrap();
    let delivery = receiver.recv().await.unwrap();
    assert_eq!(
        delivery.message().body,
        Body::Data(vec![matched.as_bytes().to_vec().into()])
    );
    receiver.accept(&delivery).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(250), receiver.recv())
            .await
            .is_err()
    );
    connection.close().await.unwrap();
}

#[tokio::test]
async fn initial_sql_is_atomic_on_real_https_and_routes_on_loopback_amqp() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut fixture = Fixture::open(store.clone()).await;
    let client = fixture.client();
    let port = fixture.port;
    let ns = NamespaceName::new("tenant").unwrap();
    let topic = EntityPath::new("events").unwrap();
    let broker = fixture.broker.handle();
    seed(&broker, &ns, &topic).await;
    let tcp = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = tcp.local_addr().unwrap();
    let mut amqp = protocol_amqp::AmqpListener::new(broker, ns.clone()).into_tcp_service(tcp);
    let amqp_retirement = amqp.retirement_handle();
    let https_retirement = fixture.listener.retirement_handle();
    let calls = async {
        let put = "/events/Subscriptions/filtered?api-version=2024-05";
        let get = "/events/Subscriptions/filtered?api-version=2024-05&enrich=False";
        let media = "Content-Type: application/atom+xml\r\n";
        let replace = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
        let body = CREATE
            .replace(">true</RequiresSession>", ">false</RequiresSession>")
            .replace("TrueFilter", "SqlFilter")
            .replace("1=1", WEST_FILTER);
        let invalid = body.replace(WEST_FILTER, "user.region =");
        let parameters = body.replace("<Parameters />", "<Parameters><binding /></Parameters>");
        let action = body.replace("<Name>$Default", "<Action /><Name>$Default");
        let before = store.snapshot().unwrap();
        for (who, headers, payload, status) in [
            ("entity", media, body.as_str(), 403),
            ("operator", media, &invalid, 400),
            ("operator", media, &parameters, 400),
            ("operator", media, &action, 400),
            ("operator", replace, &body, 400),
        ] {
            let reply = exchange(&client, port, "PUT", put, who, headers, payload).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            assert_eq!(store.snapshot().unwrap(), before);
        }
        let reply = exchange(&client, port, "GET", get, "operator", "", "").await;
        assert!(reply.starts_with("HTTP/1.1 404 "), "{reply}");

        let reply = exchange(&client, port, "PUT", put, "operator", media, &body).await;
        assert!(reply.starts_with("HTTP/1.1 201 "), "{reply}");
        assert_filtered_rule(store.clone(), &ns, &topic, "filtered");
        let created = store.snapshot().unwrap();
        let reply = exchange(&client, port, "PUT", put, "operator", media, &body).await;
        assert!(reply.starts_with("HTTP/1.1 409 "), "{reply}");
        assert_eq!(store.snapshot().unwrap(), created);
        tokio::time::timeout(
            IO_LIMIT,
            publish_region_pair(address, "events", "events/subscriptions/filtered", "west"),
        )
        .await
        .unwrap();
        amqp_retirement.request();
        https_retirement.request();
    };
    tokio::join!(amqp.serve(), fixture.listener.serve(), calls);
    amqp.finish().await;
    assert!(matches!(
        amqp.take_exit(),
        Some(protocol_amqp::AmqpListenerExit::Complete(Ok(())))
    ));
    fixture.finish().await;
    drop(store);
    assert_filtered_rule(provider.open().unwrap(), &ns, &topic, "filtered");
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
        assert_filtered_rule(machine.store().clone(), &ns, topic, "filtered");
    }
}
