use admin_api::atom::{
    https::Limits,
    rules::{RuleReads, RuleWrites},
};
use domain::{RuleFilter, RuleName, Timestamp};

use super::*;

const CATALOG: &str = "/orders/Subscriptions/workers/Rules";
const VERSION: &str = "api-version=2024-05";
const ATOM_XML: &str = "Content-Type: application/atom+xml\r\n";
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
                400,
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
    let fixture = open_fixture(store.clone(), Limits::default()).await;
    let topics =
        ["declared-current", "previous"].map(|selector| format!("sdk-rule-writes-{selector}"));
    for topic in &topics {
        seed(&fixture.broker.handle(), topic).await;
    }
    run_pinned_clients(fixture, "rule-writes").await;
    drop(store);
    let machine = StateMachine::new(provider.open().unwrap());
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
