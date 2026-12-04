use admin_api::atom::{
    https::Limits,
    rules::{RuleReads, RuleWrites},
};
use domain::{RuleFilter, RuleName, SqlRuleFilter, Timestamp};

use super::*;

const CATALOG: &str = "/orders/Subscriptions/workers/Rules";
const VERSION: &str = "api-version=2024-05";
const ATOM_XML: &str = "Content-Type: application/atom+xml\r\n";
const REPLACE_XML: &str = "Content-Type: application/atom+xml\r\nIf-Match: *\r\n";
const OLD_SQL: &str = "user.region = 'west'";
const NEW_SQL: &str = "user.region = 'east'";
const DEFAULT_SQL: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    r#"<Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlFilter">"#,
    "<SqlExpression>user.region = 'east'</SqlExpression><Parameters/></Filter>",
    "<Name>$Default</Name></RuleDescription></content></entry>",
);
const NAMED: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    r#"<Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlFilter">"#,
    "<SqlExpression>score &lt; 7</SqlExpression><Parameters/></Filter>",
    r#"<Action xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlRuleAction">"#,
    "<SqlExpression>SET user.tag = 'a&amp;b'</SqlExpression><Parameters/></Action>",
    "<Name>Selected</Name></RuleDescription></content></entry>",
);
const WRONG_FILTER_NAMESPACE: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<bus:RuleDescription xmlns:bus="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" xmlns="urn:unrelated">"#,
    r#"<bus:Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="TrueFilter">"#,
    "<bus:SqlExpression>1=1</bus:SqlExpression></bus:Filter>",
    "<bus:Name>Selected</bus:Name></bus:RuleDescription></content></entry>",
);
const SUB_MILLISECOND_PROPERTY: &str = concat!(
    r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
    r#"<RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
    r#"<Filter xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="CorrelationFilter">"#,
    "<Properties><KeyValueOfstringanyType><Key>time</Key>",
    r#"<Value xmlns:x="http://www.w3.org/2001/XMLSchema" i:type="x:dateTime">2026-01-01T00:00:00.1230000001Z</Value>"#,
    "</KeyValueOfstringanyType></Properties></Filter>",
    "<Name>Selected</Name></RuleDescription></content></entry>",
);

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn subscription(topic: &str, name: &str) -> EntityPath {
    EntityPath::new(topic)
        .unwrap()
        .subscription(&SubscriptionName::new(name).unwrap())
        .unwrap()
}

async fn open_fixture(store: impl StateStore, limits: Limits) -> Fixture {
    let ns = namespace();
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(store),
        ManualClock::at(1_000),
    ));
    let handle = broker.handle();
    let definitions =
        SubscriptionDefinitions::new(ns.clone(), handle.clone(), classify_admin_error);
    let reads = RuleReads::new(ns.clone(), definitions, handle.clone());
    let writes = RuleWrites::new(ns, reads, handle);
    let mut policy = admin_tls::policy();
    policy["bindings"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "subject": "member",
            "scope": format!("{}/orders/subscriptions/workers", admin_tls::ROOT),
            "permissions": ["manage"],
        }));
    Fixture::with_policy_and_limits(broker, writes, policy, limits).await
}

async fn seed(broker: &BrokerHandle, path: &str) {
    let topic = EntityPath::new(path).unwrap();
    assert_eq!(
        broker
            .submit(
                namespace(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default()
                }
            )
            .await
            .unwrap(),
        CommandOutcome::TopicCreated,
    );
    for name in ["workers", "workers-extra"] {
        let name = SubscriptionName::new(name).unwrap();
        let entity = topic.subscription(&name).unwrap();
        assert_eq!(
            broker
                .submit(
                    namespace(),
                    topic.clone(),
                    CommandKind::CreateSubscription {
                        name,
                        config: SubscriptionConfig::default(),
                    }
                )
                .await
                .unwrap(),
            CommandOutcome::SubscriptionCreated { entity },
        );
    }
}

#[tokio::test]
async fn real_https_rule_create_delete_is_scoped_atomic_and_survives_reopen() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut fixture = open_fixture(store.clone(), Limits::default()).await;
    seed(&fixture.broker.handle(), "orders").await;
    let before = store.snapshot().unwrap();
    let client = fixture.client();
    let port = fixture.port;
    let retire = fixture.listener.retirement_handle();
    let requests = async {
        let selected = format!("{CATALOG}/Selected?{VERSION}");
        let get = format!("{selected}&enrich=False");
        let missing = format!("/orders/Subscriptions/missing/Rules/Selected?{VERSION}");
        let sibling = format!("/orders/Subscriptions/workers-extra/Rules/Selected?{VERSION}");
        let bad_name = NAMED.replace("<Name>Selected", "<Name>Other");
        let generic_xml = NAMED.replace("</RuleDescription>", "<Extension /></RuleDescription>");
        let bad_action = NAMED.replace("SET user.tag = 'a&amp;b'", "SET sys.Subject = 'no'");
        let alternate_separator = SUB_MILLISECOND_PROPERTY.replace("01T00:", "01.00:");
        for (target, principal, header, body, status) in [
            (selected.as_str(), "sender", ATOM_XML, NAMED, 403),
            (selected.as_str(), "foreign", ATOM_XML, NAMED, 403),
            (sibling.as_str(), "member", ATOM_XML, NAMED, 403),
            (missing.as_str(), "operator", ATOM_XML, NAMED, 404),
            (
                selected.as_str(),
                "member",
                ATOM_XML,
                bad_name.as_str(),
                400,
            ),
            (
                selected.as_str(),
                "member",
                ATOM_XML,
                generic_xml.as_str(),
                501,
            ),
            (
                selected.as_str(),
                "member",
                ATOM_XML,
                bad_action.as_str(),
                400,
            ),
            (
                selected.as_str(),
                "member",
                ATOM_XML,
                WRONG_FILTER_NAMESPACE,
                501,
            ),
            (
                selected.as_str(),
                "member",
                ATOM_XML,
                SUB_MILLISECOND_PROPERTY,
                501,
            ),
            (
                selected.as_str(),
                "member",
                ATOM_XML,
                alternate_separator.as_str(),
                400,
            ),
            (
                selected.as_str(),
                "member",
                "Content-Type: application/atom+xml\r\nIf-Match: *\r\n",
                NAMED,
                501,
            ),
        ] {
            let reply = exchange(&client, port, "PUT", target, principal, header, body).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            assert_eq!(store.snapshot().unwrap(), before);
        }
        let reply = exchange(&client, port, "PUT", &selected, "member", ATOM_XML, NAMED).await;
        assert!(
            reply.starts_with("HTTP/1.1 201 ")
                && reply.contains("<CreatedAt>1970-01-01T00:00:01.000Z</CreatedAt>"),
            "{reply}"
        );
        let reply = exchange(&client, port, "GET", &get, "operator", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ")
                && reply.contains("score &lt; 7")
                && reply.contains("SET user.tag = &apos;a&amp;b&apos;"),
            "{reply}"
        );
        let created = store.snapshot().unwrap();
        for (verb, principal, header, body, status) in [
            ("PUT", "member", ATOM_XML, NAMED, 409),
            ("DELETE", "sender", "", "", 403),
            ("DELETE", "foreign", "", "", 403),
            ("DELETE", "member", "If-Match: *\r\n", "", 400),
            ("DELETE", "member", "", "nonempty", 415),
        ] {
            let reply = exchange(&client, port, verb, &selected, principal, header, body).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            assert_eq!(store.snapshot().unwrap(), created);
        }
        let reply = exchange(&client, port, "DELETE", &selected, "member", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ") && reply.ends_with("\r\n\r\n"),
            "{reply}"
        );
        let deleted = store.snapshot().unwrap();
        for (verb, target) in [("DELETE", &selected), ("GET", &get)] {
            let reply = exchange(&client, port, verb, target, "operator", "", "").await;
            assert!(
                reply.starts_with("HTTP/1.1 404 ") && reply.contains("<Error><Code>404</Code>"),
                "{reply}"
            );
        }
        assert_eq!(store.snapshot().unwrap(), deleted);
        // The same fixed owner time was used for setup and every mutation.
        assert_eq!(deleted, before);
        retire.request();
    };
    tokio::time::timeout(IO_LIMIT, async {
        tokio::join!(fixture.listener.serve(), requests)
    })
    .await
    .unwrap();
    fixture.finish().await;
    drop(store);

    let store = provider.open().unwrap();
    assert_eq!(store.snapshot().unwrap(), before);
    let mut constrained = open_fixture(
        store.clone(),
        Limits {
            reply_bytes: 128,
            ..Limits::default()
        },
    )
    .await;
    let client = constrained.client();
    let port = constrained.port;
    let retire = constrained.listener.retirement_handle();
    let request = async {
        let target = format!("{CATALOG}/Selected?{VERSION}");
        let reply = exchange(&client, port, "PUT", &target, "member", ATOM_XML, NAMED).await;
        assert!(
            reply.starts_with("HTTP/1.1 413 ") && reply.contains("<Error><Code>413</Code>"),
            "{reply}"
        );
        retire.request();
    };
    tokio::time::timeout(IO_LIMIT, async {
        tokio::join!(constrained.listener.serve(), request)
    })
    .await
    .unwrap();
    constrained.finish().await;
    drop(store);
    assert_eq!(provider.open().unwrap().snapshot().unwrap(), before);
}

#[tokio::test]
async fn real_https_update_only_replaces_the_existing_sql_default() {
    use admin_api::atom::subscription::{SubscriptionBackend, SubscriptionWrite};

    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut fixture = open_fixture(store.clone(), Limits::default()).await;
    let broker = fixture.broker.handle();
    seed(&broker, "orders").await;
    let topic = EntityPath::new("orders").unwrap();
    let name = SubscriptionName::new("filtered").unwrap();
    let path = topic.subscription(&name).unwrap();
    broker
        .write_subscription(
            namespace(),
            topic,
            name,
            SubscriptionWrite::Create {
                config: SubscriptionConfig::default(),
                initial_sql: Some(SqlRuleFilter::new(OLD_SQL)),
            },
        )
        .await
        .unwrap();
    let key = keys::subscription_rule(&namespace(), &path, &RuleName::new("$Default").unwrap());
    let before = store.snapshot().unwrap();
    let client = fixture.client();
    let port = fixture.port;
    let retire = fixture.listener.retirement_handle();
    let requests = async {
        let put = "/orders/Subscriptions/filtered/Rules/$Default?api-version=2024-05";
        let invalid_sql = DEFAULT_SQL.replace(NEW_SQL, "user.region =");
        let parameter =
            DEFAULT_SQL.replace("<Parameters/>", "<Parameters><Value>7</Value></Parameters>");
        let action = DEFAULT_SQL.replace(
            "</Filter>",
            concat!(
                "</Filter>",
                r#"<Action xmlns:i="http://www.w3.org/2001/XMLSchema-instance" i:type="SqlRuleAction">"#,
                "<SqlExpression>SET user.tag = 'updated'</SqlExpression><Parameters/></Action>",
            ),
        );
        let wrong_name = DEFAULT_SQL.replace("$Default", "other");
        let conditional = "Content-Type: application/atom+xml\r\nIf-Match: \"other\"\r\n";
        for (target, who, headers, body, status) in [
            (put, "member", REPLACE_XML, DEFAULT_SQL, 403),
            (put, "sender", REPLACE_XML, DEFAULT_SQL, 403),
            (put, "operator", conditional, DEFAULT_SQL, 400),
            (put, "operator", REPLACE_XML, invalid_sql.as_str(), 400),
            (put, "operator", REPLACE_XML, parameter.as_str(), 501),
            (put, "operator", REPLACE_XML, action.as_str(), 501),
            (put, "operator", REPLACE_XML, wrong_name.as_str(), 400),
            (put, "operator", ATOM_XML, DEFAULT_SQL, 409),
            (
                "/orders/Subscriptions/missing/Rules/$Default?api-version=2024-05",
                "operator",
                REPLACE_XML,
                DEFAULT_SQL,
                404,
            ),
            (
                "/orders/Subscriptions/workers/Rules/$Default?api-version=2024-05",
                "member",
                REPLACE_XML,
                DEFAULT_SQL,
                501,
            ),
        ] {
            let reply = exchange(&client, port, "PUT", target, who, headers, body).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            assert_eq!(store.snapshot().unwrap(), before);
        }
        let reply = exchange(
            &client,
            port,
            "PUT",
            put,
            "operator",
            REPLACE_XML,
            DEFAULT_SQL,
        )
        .await;
        assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
        let (_, body) = reply.split_once("\r\n\r\n").unwrap();
        let entry = roxmltree::Document::parse(body).unwrap();
        let expression = entry
            .descendants()
            .find(|node| node.has_tag_name("SqlExpression"))
            .and_then(|node| node.text());
        assert_eq!(expression, Some(NEW_SQL));
        retire.request();
    };
    tokio::time::timeout(IO_LIMIT, async {
        tokio::join!(fixture.listener.serve(), requests)
    })
    .await
    .unwrap();
    fixture.finish().await;
    drop(store);
    let store = provider.open().unwrap();
    let mut expected = before.into_entries();
    let (_, prior) = expected.iter_mut().find(|(row, _)| row == &key).unwrap();
    let mut rule = domain::codec::rule::decode(prior).unwrap();
    assert_eq!(rule.filter, RuleFilter::Sql(SqlRuleFilter::new(OLD_SQL)));
    rule.filter = RuleFilter::Sql(SqlRuleFilter::new(NEW_SQL));
    *prior = domain::codec::rule::encode(&rule).unwrap();
    assert_eq!(store.snapshot().unwrap().into_entries(), expected);
}

#[tokio::test]
async fn rule_create_entry_media_type_stores_only_the_supported_named_rule() {
    const ENTRY: &str = "Content-Type: application/atom+xml;type=entry;charset=utf-8\r\n";
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut fixture = open_fixture(store.clone(), Limits::default()).await;
    seed(&fixture.broker.handle(), "orders").await;
    let before = store.snapshot().unwrap();
    let client = fixture.client();
    let port = fixture.port;
    let retire = fixture.listener.retirement_handle();
    let selected = format!("{CATALOG}/Selected?{VERSION}");
    let sibling = format!("/orders/Subscriptions/workers-extra/Rules/Selected?{VERSION}");
    let with_declaration = format!("<?xml version=\"1.0\" encoding=\"utf-8\"?>{NAMED}");
    let empty_action = NAMED
        .replace(
            "<SqlExpression>SET user.tag = 'a&amp;b'</SqlExpression><Parameters/>",
            "",
        )
        .replace("i:type=\"SqlRuleAction\"", "i:type=\"EmptyRuleAction\"");
    let requests = async {
        for (target, header, body, status) in [
            (sibling.as_str(), ENTRY, NAMED, 403),
            (
                selected.as_str(),
                "Content-Type: application/atom+xml;type=entry;charset=utf-8;type=feed\r\n",
                NAMED,
                415,
            ),
            (selected.as_str(), ENTRY, with_declaration.as_str(), 400),
            (selected.as_str(), ENTRY, empty_action.as_str(), 501),
        ] {
            let reply = exchange(&client, port, "PUT", target, "member", header, body).await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            assert_eq!(store.snapshot().unwrap(), before);
        }
        let reply = exchange(&client, port, "PUT", &selected, "member", ENTRY, NAMED).await;
        assert!(reply.starts_with("HTTP/1.1 201 "), "{reply}");
        retire.request();
    };
    tokio::time::timeout(IO_LIMIT, async {
        tokio::join!(fixture.listener.serve(), requests)
    })
    .await
    .unwrap();
    fixture.finish().await;
    drop(store);

    let store = provider.open().unwrap();
    let target = subscription("orders", "workers");
    let name = RuleName::new("Selected").unwrap();
    let key = domain::keys::subscription_rule(&namespace(), &target, &name);
    let actual = store.snapshot().unwrap().into_entries();
    let (added, unchanged): (Vec<_>, Vec<_>) = actual.into_iter().partition(|(row, _)| row == &key);
    assert_eq!(added.len(), 1);
    assert_eq!(unchanged, before.into_entries());
    let rule = StateMachine::new(store)
        .rules(&namespace(), &target, 0, 10)
        .unwrap()
        .into_iter()
        .find(|rule| rule.name == name)
        .unwrap();
    assert_eq!(rule.name.display_name(), "Selected");
    assert_eq!(
        rule.filter,
        RuleFilter::Sql(domain::SqlRuleFilter::new("score < 7"))
    );
    assert_eq!(
        rule.action,
        Some(domain::SqlRuleAction::new("SET user.tag = 'a&b'"))
    );
    assert_eq!(rule.created_at, Timestamp::from_millis(1_000));
    println!("SWITCHYARD_RULE_ENTRY_CREATE status=201 durable_effect=exact_named_rule_added");
}

#[tokio::test]
#[ignore = "requires two fresh approved .NET entries and isolated HTTPS custody arguments"]
async fn pinned_clients_create_delete_stored_rules_over_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut fixture = open_fixture(store.clone(), Limits::default()).await;
    let pins = ["declared-current", "previous"];
    let topics = pins.map(|selector| format!("sdk-rule-writes-{selector}"));
    let update_topics = pins.map(|selector| format!("sdk-rule-update-{selector}"));
    for topic in &topics {
        seed(&fixture.broker.handle(), topic).await;
    }
    let ns = namespace();
    let sibling_name = SubscriptionName::new("workers-extra").unwrap();
    let default = RuleName::new(domain::DEFAULT_RULE_NAME).unwrap();
    let mut preserved = Vec::new();
    for topic in &update_topics {
        seed(&fixture.broker.handle(), topic).await;
        let parent = EntityPath::new(topic.as_str()).unwrap();
        let sibling = parent.subscription(&sibling_name).unwrap();
        let shadow = sibling.dead_letter_queue().unwrap();
        for key in [
            keys::topic_config(&ns, &parent),
            keys::entity_metadata(&ns, &parent),
            keys::topic_subscription(&ns, &parent, &sibling_name),
            keys::entity_metadata(&ns, &sibling),
            keys::queue_config(&ns, &sibling),
            keys::queue_config(&ns, &shadow),
            keys::subscription_rule(&ns, &sibling, &default),
        ] {
            let bytes = store.get(&key).unwrap().unwrap();
            preserved.push((key, bytes));
        }
    }

    serve_pinned_clients(&mut fixture, "rule-writes").await;
    let socket = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = socket.local_addr().unwrap();
    let mut amqp = protocol_amqp::AmqpListener::new(fixture.broker.handle(), ns.clone())
        .into_tcp_service(socket);
    let retire = amqp.retirement_handle();
    let routing = async {
        for topic in &update_topics {
            let filtered = subscription(topic, "filtered");
            subscription_definitions::publish_region_pair(
                address,
                topic,
                filtered.as_str(),
                "east",
            )
            .await;
        }
        retire.request();
    };
    tokio::time::timeout(IO_LIMIT, async { tokio::join!(amqp.serve(), routing) })
        .await
        .unwrap();
    amqp.finish().await;
    assert!(matches!(
        amqp.take_exit(),
        Some(protocol_amqp::AmqpListenerExit::Complete(Ok(())))
    ));
    fixture.finish().await;
    drop(store);

    let machine = StateMachine::new(provider.open().unwrap());
    for (key, bytes) in preserved {
        assert_eq!(machine.store().get(&key).unwrap(), Some(bytes));
    }
    for topic in update_topics {
        let target = subscription(&topic, "filtered");
        let rules = machine.admin_rule_catalog(&ns, &target).unwrap();
        assert_eq!(rules.len(), 1);
        let rule = &rules[0];
        assert_eq!(rule.name, default);
        assert_eq!(rule.created_at, Timestamp::from_millis(1_000));
        assert_eq!(rule.filter, RuleFilter::Sql(SqlRuleFilter::new(NEW_SQL)));
        assert!(rule.action.is_none());
        assert!(
            machine
                .store()
                .scan_keys(&keys::message_prefix(&ns, &target), 1)
                .unwrap()
                .is_empty()
        );
        let sibling = subscription(&topic, "workers-extra");
        assert_eq!(machine.ready_sequences(&ns, &sibling, 3).unwrap().len(), 2);
    }

    for topic in topics {
        let rules = machine
            .rules(&namespace(), &subscription(&topic, "workers"), 0, 100)
            .unwrap();
        assert_eq!(
            rules
                .iter()
                .map(|rule| rule.name.as_str())
                .collect::<Vec<_>>(),
            [domain::DEFAULT_RULE_NAME, "correlation", "false-rule"],
        );
        assert_eq!(rules[0].filter, RuleFilter::True);
        assert_eq!(rules[2].filter, RuleFilter::False);
        let RuleFilter::Correlation(filter) = &rules[1].filter else {
            panic!("expected a stored correlation rule");
        };
        for (name, value) in [
            ("int", amqp::Value::Int(7)),
            ("long", amqp::Value::Long(7)),
            ("space", amqp::Value::String(" \t".into())),
        ] {
            assert_eq!(
                filter.application_properties[name].as_bytes(),
                serde_amqp::to_vec(&value).unwrap()
            );
        }
        let sibling = machine
            .rules(&namespace(), &subscription(&topic, "workers-extra"), 0, 100)
            .unwrap();
        assert_eq!(sibling.len(), 1);
        assert_eq!(
            sibling[0].name,
            RuleName::new(domain::DEFAULT_RULE_NAME).unwrap()
        );
        assert_eq!(sibling[0].filter, RuleFilter::True);
    }
}
