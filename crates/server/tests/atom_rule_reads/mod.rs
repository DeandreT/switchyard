use admin_api::atom::rules::RuleReads;
use domain::{
    CorrelationFilter, CorrelationValue, RuleFilter, RuleName, SqlRuleAction, SqlRuleFilter,
};
use storage::WriteBatch;

use super::*;

const CATALOG: &str = "/orders/Subscriptions/workers/Rules";
const GET: &str = "api-version=2024-05&enrich=False";

async fn fixture(store: impl StateStore) -> Fixture {
    let namespace = NamespaceName::new("tenant").unwrap();
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(store),
        ManualClock::at(1_000),
    ));
    let handle = broker.handle();
    let definitions =
        SubscriptionDefinitions::new(namespace.clone(), handle.clone(), classify_admin_error);
    let handler = RuleReads::new(namespace, definitions, handle);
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

async fn seed(broker: &BrokerHandle, count: u32) {
    let ns = NamespaceName::new("tenant").unwrap();
    let topic = EntityPath::new("orders").unwrap();
    assert_eq!(
        broker
            .submit(
                ns.clone(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                }
            )
            .await
            .unwrap(),
        CommandOutcome::TopicCreated
    );
    for name in ["workers", "workers-extra"] {
        let name = SubscriptionName::new(name).unwrap();
        let entity = topic.subscription(&name).unwrap();
        assert_eq!(
            broker
                .submit(
                    ns.clone(),
                    topic.clone(),
                    CommandKind::CreateSubscription {
                        name,
                        config: SubscriptionConfig::default(),
                    }
                )
                .await
                .unwrap(),
            CommandOutcome::SubscriptionCreated { entity }
        );
    }
    let target = topic
        .subscription(&SubscriptionName::new("workers").unwrap())
        .unwrap();
    assert_eq!(
        broker
            .submit(
                ns.clone(),
                target.clone(),
                CommandKind::CreateRuleWithAction {
                    name: RuleName::new("Z-Selected").unwrap(),
                    filter: RuleFilter::Sql(SqlRuleFilter::new("score < 7")),
                    action: SqlRuleAction::new("SET user.tag = 'a&b'"),
                }
            )
            .await
            .unwrap(),
        CommandOutcome::RuleCreated
    );
    for index in (1..=count).rev() {
        let filter = if index == 1 {
            let scalar =
                |value| CorrelationValue::new(serde_amqp::to_vec(&value).unwrap()).unwrap();
            RuleFilter::Correlation(CorrelationFilter {
                subject: Some("route<&>".into()),
                message_id: Some(" \t".into()),
                application_properties: [
                    ("int".into(), scalar(amqp::Value::Int(7))),
                    ("long".into(), scalar(amqp::Value::Long(7))),
                    (" ".into(), scalar(amqp::Value::String(" \t".into()))),
                ]
                .into(),
                ..CorrelationFilter::default()
            })
        } else {
            RuleFilter::False
        };
        assert_eq!(
            broker
                .submit(
                    ns.clone(),
                    target.clone(),
                    CommandKind::CreateRule {
                        name: RuleName::new(format!("r{index:03}")).unwrap(),
                        filter,
                    }
                )
                .await
                .unwrap(),
            CommandOutcome::RuleCreated
        );
    }
}

#[tokio::test]
async fn real_https_rule_reads_scope_errors_and_paging_do_not_mutate_fjall() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let mut fixture = fixture(store.clone()).await;
    let handle = fixture.broker.handle();
    seed(&handle, 2).await;
    let before = store.snapshot().unwrap();
    let client = fixture.client();
    let port = fixture.port;
    let retire = fixture.listener.retirement_handle();
    let requests = async {
        let get = format!("{CATALOG}/%24Default?{GET}");
        let page = format!("{CATALOG}?{GET}&%24skip=0&%24top=2");
        let second = format!("{CATALOG}?{GET}&$skip=2&$top=2");
        let missing = format!("{CATALOG}/missing?{GET}");
        let sibling = format!("/orders/Subscriptions/workers-extra/Rules/$Default?{GET}");
        let nonexistent = format!("/orders/Subscriptions/missing/Rules?{GET}&$skip=0&$top=2");
        for (method, path, principal, status) in [
            ("GET", get.as_str(), "foreign", 403),
            ("GET", page.as_str(), "sender", 403),
            ("GET", sibling.as_str(), "member", 403),
            ("GET", missing.as_str(), "member", 404),
            ("GET", nonexistent.as_str(), "operator", 404),
            (
                "GET",
                &format!("{CATALOG}?{GET}&$skip=0&$top=101"),
                "member",
                400,
            ),
            (
                "GET",
                &format!("{CATALOG}?{GET}&$skip=4294967296&$top=1"),
                "member",
                400,
            ),
            ("GET", &format!("{CATALOG}?{GET}&$skip=0"), "member", 400),
            (
                "GET",
                &format!("{page}&definition-only=true"),
                "member",
                400,
            ),
            (
                "PUT",
                &format!("{CATALOG}/Z-Selected?api-version=2024-05"),
                "operator",
                400,
            ),
            (
                "DELETE",
                &format!("{CATALOG}/Z-Selected?api-version=2024-05"),
                "operator",
                400,
            ),
        ] {
            let reply = exchange(&client, port, method, path, principal, "", "").await;
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            if status == 404 {
                assert!(reply.contains("<Error><Code>404</Code><Detail>subscription or rule not found</Detail></Error>"), "{reply}");
            }
        }
        let reply = exchange(&client, port, "GET", &get, "member", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 200 ")
                && reply.contains("<Name>$Default</Name>")
                && reply.contains("i:type=\"TrueFilter\"")
                && reply.contains("<CreatedAt>1970-01-01T00:00:01.000Z</CreatedAt>"),
            "{reply}"
        );
        let names = |reply: String| {
            assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
            let (_, body) = reply.split_once("\r\n\r\n").unwrap();
            let xml = roxmltree::Document::parse(body).unwrap();
            assert_eq!(xml.root_element().tag_name().name(), "feed");
            xml.descendants()
                .filter(|node| node.has_tag_name("Name"))
                .map(|node| node.text().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(exchange(&client, port, "GET", &page, "member", "", "").await),
            ["$Default", "r001"]
        );
        assert_eq!(
            names(exchange(&client, port, "GET", &second, "operator", "", "").await),
            ["r002", "Z-Selected"]
        );
        let beyond = format!("{CATALOG}?{GET}&$skip=4&$top=2");
        assert!(
            names(exchange(&client, port, "GET", &beyond, "operator", "", "").await).is_empty()
        );

        assert_eq!(store.snapshot().unwrap(), before);
        // Keep the outer rule valid and change a scalar outside the first
        // page. Only malformed scalars should poison that earlier page.
        let ns = NamespaceName::new("tenant").unwrap();
        let subscription = EntityPath::new("orders")
            .unwrap()
            .subscription(&SubscriptionName::new("workers").unwrap())
            .unwrap();
        let key =
            keys::subscription_rule(&ns, &subscription, &RuleName::new("Z-Selected").unwrap());
        let value = store.get(&key).unwrap().unwrap();
        let mut changed = domain::codec::rule::decode(&value).unwrap();
        let with_scalar = |bytes| {
            RuleFilter::Correlation(CorrelationFilter {
                application_properties: [("value".into(), CorrelationValue::new(bytes).unwrap())]
                    .into(),
                ..CorrelationFilter::default()
            })
        };
        changed.filter = with_scalar(serde_amqp::to_vec(&amqp::Value::Uint(7)).unwrap());
        store
            .apply(
                WriteBatch::default()
                    .put(key.clone(), domain::codec::rule::encode(&changed).unwrap()),
            )
            .unwrap();
        assert_eq!(
            names(exchange(&client, port, "GET", &page, "member", "", "").await),
            ["$Default", "r001"]
        );
        let reply = exchange(&client, port, "GET", &second, "member", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 501 ") && reply.contains("<Error><Code>501</Code>"),
            "{reply}"
        );
        changed.filter = with_scalar(vec![255]);
        store
            .apply(
                WriteBatch::default()
                    .put(key.clone(), domain::codec::rule::encode(&changed).unwrap()),
            )
            .unwrap();
        let corrupt = store.snapshot().unwrap();
        let reply = exchange(&client, port, "GET", &page, "member", "", "").await;
        assert!(
            reply.starts_with("HTTP/1.1 500 ") && reply.contains("<Error><Code>500</Code>"),
            "{reply}"
        );
        assert_eq!(store.snapshot().unwrap(), corrupt);
        store.apply(WriteBatch::default().put(key, value)).unwrap();
        retire.request();
    };
    tokio::time::timeout(IO_LIMIT, async {
        tokio::join!(fixture.listener.serve(), requests)
    })
    .await
    .unwrap();
    fixture.finish().await;
    drop(store);
    assert_eq!(provider.open().unwrap().snapshot().unwrap(), before);
}

#[tokio::test]
#[ignore = "requires two fresh approved .NET entries and isolated HTTPS custody arguments"]
async fn pinned_clients_get_and_page_stored_rules_over_real_loopback_https() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let store = provider.open().unwrap();
    let fixture = fixture(store.clone()).await;
    seed(&fixture.broker.handle(), 99).await;
    let before = store.snapshot().unwrap();
    run_pinned_clients(fixture, "rule-reads").await;
    drop(store);
    assert_eq!(provider.open().unwrap().snapshot().unwrap(), before);
}
